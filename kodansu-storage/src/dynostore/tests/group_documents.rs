// Copyright ⓒ 2026 Popsink SAS
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! The decomposed group objects through the storage trait (#359).

use std::{
    collections::BTreeMap,
    fmt::{self, Debug, Display},
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, SystemTime},
};

use async_trait::async_trait;

use crate::{GroupStorage as _, LogStorage as _, MetadataStorage as _, PrincipalStorage as _};
use bytes::Bytes;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    ObjectStoreExt, PutMultipartOptions, PutOptions, PutPayload, PutResult, memory::InMemory,
    path::Path,
};

use kodansu_sans_io::{
    ErrorCode, create_topics_request::CreatableTopic, join_group_response::JoinGroupResponseMember,
};

use kodansu_sans_io::{acl, resource};

use crate::{
    AclBinding, AclFilter, AssignmentDoc, AssignmentOutcome, ConsumerGroupState, Error,
    GROUP_SCHEMA_VERSION, GenerationDoc, GroupDetail, GroupDetailResponse, GroupSchema, MemberDoc,
    MemberRef, NamedGroupDetail, OffsetCommitRequest, Result, Topition, UpdateError, WILDCARD_HOST,
    dynostore::{
        DynoStore,
        tests::{init_tracing, legacy_group_exists, seed_legacy_group},
    },
};

const CLUSTER: &str = "tansu";
const NODE: i32 = 111;

fn member(last_contact_ms: i64) -> MemberDoc {
    MemberDoc {
        last_contact_ms,
        session_timeout_ms: 45_000,
        ..Default::default()
    }
}

/// Wall-clock milliseconds, as the broker stamps them.
///
/// A member document is judged against the clock on the read path (#523), so a
/// test that wants a *live* member has to stamp one — a literal
/// `last_contact_ms` is a member that fell silent in 1970.
fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .map(|elapsed| elapsed.as_millis() as i64)
        .unwrap_or_default()
}

fn generation(generation_id: i32) -> GenerationDoc {
    GenerationDoc {
        generation_id,
        session_timeout_ms: 45_000,
        ..Default::default()
    }
}

/// The detail a describe found, or `None` when it answered an error code.
/// Reaching into the response is what a test has to do to assert on it —
/// `NamedGroupDetail` is a projection type with constructors and no readers.
fn detail_of(named: &NamedGroupDetail) -> Option<GroupDetail> {
    match &named.response {
        GroupDetailResponse::Found(detail) => Some(detail.clone()),
        GroupDetailResponse::ErrorCode(_) | GroupDetailResponse::Dead => None,
    }
}

fn state_of(named: &NamedGroupDetail) -> Option<ConsumerGroupState> {
    detail_of(named).map(|detail| ConsumerGroupState::from(&detail))
}

/// What a listing reports, as `(group id, state)` — the two things a caller
/// reads off it.
async fn listing(
    storage: &DynoStore,
    states_filter: Option<&[String]>,
) -> Result<Vec<(String, Option<String>)>> {
    storage.list_groups(states_filter).await.map(|listed| {
        listed
            .into_iter()
            .map(|group| (group.group_id, group.group_state))
            .collect()
    })
}

fn assignment(generation_id: i32) -> AssignmentDoc {
    AssignmentDoc {
        generation_id,
        leader: "m-1".into(),
        protocol_type: "consumer".into(),
        protocol_name: "range".into(),
        assignments: BTreeMap::from([("m-1".to_owned(), Bytes::from_static(&[1, 2]))]),
        assigned_at_ms: 9,
    }
}

/// Each document lands on the key the layout says it does. Pinned as literal
/// paths because the layout is the contract with every other reader of the
/// bucket — a rename is a migration, not a refactor.
#[tokio::test]
async fn each_document_lands_where_the_layout_says() -> Result<()> {
    let _guard = init_tracing()?;

    let bucket = InMemory::new();
    let storage = DynoStore::new(CLUSTER, NODE, bucket.clone());

    _ = storage
        .write_group_member("g-1", "m-1", member(1_000), None)
        .await
        .expect("member");

    _ = storage
        .update_group_generation("g-1", generation(7), None)
        .await
        .expect("generation");

    _ = storage
        .create_group_assignment("g-1", 7, assignment(7))
        .await?;

    for expected in [
        format!("clusters/{CLUSTER}/groups/consumers/g-1/members/m-1.json"),
        format!("clusters/{CLUSTER}/groups/consumers/g-1/generation.json"),
        format!("clusters/{CLUSTER}/groups/consumers/g-1/assignment/0000000007.json"),
    ] {
        assert!(
            bucket.get(&Path::from(expected.clone())).await.is_ok(),
            "{expected} is missing",
        );
    }

    Ok(())
}

/// A member document round-trips, and the CAS is what stops a stale writer:
/// the second write with the same version loses and is handed what is stored,
/// rather than clobbering a subscription a join has just changed.
#[tokio::test]
async fn a_member_write_with_a_spent_version_loses_and_is_handed_the_current() -> Result<()> {
    let _guard = init_tracing()?;

    let storage = DynoStore::new(CLUSTER, NODE, InMemory::new());

    let first = storage
        .write_group_member("g-1", "m-1", member(1_000), None)
        .await
        .expect("create");

    assert_eq!(
        Some(member(1_000)),
        storage
            .read_group_member("g-1", "m-1")
            .await?
            .map(|(doc, _)| doc)
    );

    let second = member(2_000).bumped();
    let version = storage
        .write_group_member("g-1", "m-1", second.clone(), Some(first.clone()))
        .await
        .expect("cas");

    match storage
        .write_group_member("g-1", "m-1", member(3_000), Some(first))
        .await
    {
        Err(UpdateError::Outdated { current, .. }) => assert_eq!(second, *current),
        otherwise => panic!("a spent version must lose the CAS: {otherwise:?}"),
    }

    // The winner's document is what is stored.
    assert_eq!(
        Some((second, version)),
        storage.read_group_member("g-1", "m-1").await?
    );

    Ok(())
}

/// Absent is an answer, not a failure: a group with no generation, a member
/// with no document, a generation with no assignment.
#[tokio::test]
async fn what_was_never_written_reads_as_absent() -> Result<()> {
    let _guard = init_tracing()?;

    let storage = DynoStore::new(CLUSTER, NODE, InMemory::new());

    assert_eq!(None, storage.read_group_generation("g-1").await?);
    assert_eq!(None, storage.read_group_member("g-1", "m-1").await?);
    assert_eq!(None, storage.read_group_assignment("g-1", 7).await?);
    assert!(storage.list_group_members("g-1").await?.is_empty());

    // Deleting one is the outcome asked for, not an error.
    storage.delete_group_member("g-1", "m-1").await?;

    Ok(())
}

/// Members are listed by id, and a deleted one leaves the listing.
#[tokio::test]
async fn members_are_listed_by_id() -> Result<()> {
    let _guard = init_tracing()?;

    let storage = DynoStore::new(CLUSTER, NODE, InMemory::new());

    for member_id in ["m-1", "m-2"] {
        _ = storage
            .write_group_member("g-1", member_id, member(1_000), None)
            .await
            .expect("member");
    }

    // A second group's members must not appear in the first group's listing.
    _ = storage
        .write_group_member("g-2", "m-3", member(1_000), None)
        .await
        .expect("member");

    assert_eq!(
        vec!["m-1".to_owned(), "m-2".to_owned()],
        storage
            .list_group_members("g-1")
            .await?
            .into_keys()
            .collect::<Vec<_>>()
    );

    storage.delete_group_member("g-1", "m-1").await?;

    assert_eq!(
        vec!["m-2".to_owned()],
        storage
            .list_group_members("g-1")
            .await?
            .into_keys()
            .collect::<Vec<_>>()
    );

    Ok(())
}

/// A member document no generation names is reclaimed once it is old enough
/// (#486).
///
/// The bucket held **46 686** of these for **348** live members, growing
/// ~24 k/day: the document is written before the generation admits the member,
/// and nothing deletes one for an id the generation never admitted — the sweep
/// only iterates `generation.members`, `leave` only deletes the member that
/// left, and group expiry only fires after seven days of a group being entirely
/// idle, which a busy group never is.
#[tokio::test]
async fn a_member_document_no_generation_names_is_reclaimed() -> Result<()> {
    let _guard = init_tracing()?;

    let storage = DynoStore::new(CLUSTER, NODE, InMemory::new());
    let now = SystemTime::now();

    for member_id in ["named", "abandoned"] {
        _ = storage
            .write_group_member("g-1", member_id, member(1_000), None)
            .await
            .expect("member");
    }

    _ = storage
        .update_group_generation(
            "g-1",
            GenerationDoc {
                members: BTreeMap::from([("named".into(), MemberRef::default())]),
                ..generation(0)
            },
            None,
        )
        .await
        .expect("generation");

    // Not yet: both documents were written a moment ago, and one of them could
    // be a join this maintenance tick is racing.
    storage.maintain(now).await?;

    assert_eq!(
        vec!["abandoned".to_owned(), "named".to_owned()],
        storage
            .list_group_members("g-1")
            .await?
            .into_keys()
            .collect::<Vec<_>>(),
        "a document younger than the orphan age is left alone"
    );

    // An hour on, the unnamed one is unreachable: no join is still in flight for
    // it, the sweep will never see it, and nothing will ever read it again.
    storage.maintain(now + Duration::from_hours(2)).await?;

    assert_eq!(
        vec!["named".to_owned()],
        storage
            .list_group_members("g-1")
            .await?
            .into_keys()
            .collect::<Vec<_>>(),
        "the orphan is reclaimed and the member the generation names is not"
    );

    // And the group itself survives: reclaiming a document is not expiring a
    // group, whose retention is seven days of no activity at all.
    assert!(storage.read_group_generation("g-1").await?.is_some());

    Ok(())
}

/// A group with no generation at all still has its aged member documents
/// reclaimed — absent is a verdict, not a reason to keep them: nothing names
/// them, and after the orphan age nothing is about to.
#[tokio::test]
async fn member_documents_of_a_group_with_no_generation_are_reclaimed() -> Result<()> {
    let _guard = init_tracing()?;

    let storage = DynoStore::new(CLUSTER, NODE, InMemory::new());
    let now = SystemTime::now();

    _ = storage
        .write_group_member("g-1", "m-1", member(1_000), None)
        .await
        .expect("member");

    storage.maintain(now + Duration::from_hours(2)).await?;

    assert!(storage.list_group_members("g-1").await?.is_empty());

    Ok(())
}

/// What the reclaim will and will not judge (#486).
///
/// The round trip is the safety property: a member id is client-chosen, so a
/// name parsed one way and compared against a member set written another way is
/// how a live member's document gets deleted. Anything that does not rebuild
/// into the very location listed is not a member document as far as this is
/// concerned.
#[tokio::test]
async fn only_a_member_document_that_rebuilds_its_own_name_is_judged() -> Result<()> {
    let _guard = init_tracing()?;

    let storage = DynoStore::new(CLUSTER, NODE, InMemory::new());
    let root = Path::from(format!("clusters/{CLUSTER}/groups/consumers/"));

    let member = |group: &str, member: &str| {
        storage.member_document_of(
            &root,
            &Path::from(format!("{root}/{group}/members/{member}")),
        )
    };

    assert_eq!(
        Some(("g-1".to_owned(), "m-1".to_owned())),
        member("g-1", "m-1.json")
    );

    // A member id with a delimiter in it spans two path components, and is
    // rebuilt from both.
    assert_eq!(
        Some(("g-1".to_owned(), "consumer-1/0".to_owned())),
        member("g-1", "consumer-1/0.json")
    );

    // Not a member document: the group's other objects, and the members prefix
    // itself.
    assert_eq!(
        None,
        storage.member_document_of(&root, &Path::from(format!("{root}/g-1/generation.json")))
    );
    assert_eq!(
        None,
        storage.member_document_of(
            &root,
            &Path::from(format!("{root}/g-1/offsets/topic/0000000000.json"))
        )
    );
    assert_eq!(None, member("g-1", "not-json"));

    // And nothing outside the consumer tree, whatever it is named.
    assert_eq!(
        None,
        storage.member_document_of(
            &root,
            &Path::from(format!("clusters/{CLUSTER}/topics/g-1/members/m-1.json"))
        )
    );

    Ok(())
}

/// The generation CAS: a create wins once, and a stale version is handed the
/// current document so the caller can re-apply its change to it.
#[tokio::test]
async fn a_generation_is_created_once_and_then_only_cas_moves_it() -> Result<()> {
    let _guard = init_tracing()?;

    let storage = DynoStore::new(CLUSTER, NODE, InMemory::new());

    let version = storage
        .update_group_generation("g-1", generation(0), None)
        .await
        .expect("create");

    // A second create loses: this is how two replicas racing to birth the same
    // group cannot both win.
    match storage
        .update_group_generation("g-1", generation(0), None)
        .await
    {
        Err(UpdateError::Outdated { current, .. }) => assert_eq!(generation(0), *current),
        otherwise => panic!("a second create must lose: {otherwise:?}"),
    }

    let next = generation(1).bumped();
    _ = storage
        .update_group_generation("g-1", next.clone(), Some(version.clone()))
        .await
        .expect("cas");

    match storage
        .update_group_generation("g-1", generation(1), Some(version))
        .await
    {
        Err(UpdateError::Outdated { current, .. }) => assert_eq!(next, *current),
        otherwise => panic!("a spent version must lose the CAS: {otherwise:?}"),
    }

    Ok(())
}

/// The assignment is create-only, and the writer that finds it already there
/// adopts it. Overwriting would break the memoization every non-leader relies
/// on — an object that is immutable can be cached forever.
#[tokio::test]
async fn an_assignment_is_adopted_rather_than_overwritten() -> Result<()> {
    let _guard = init_tracing()?;

    let storage = DynoStore::new(CLUSTER, NODE, InMemory::new());

    assert!(matches!(
        storage
            .create_group_assignment("g-1", 7, assignment(7))
            .await?,
        AssignmentOutcome::Created(_)
    ));

    let usurper = AssignmentDoc {
        leader: "m-2".into(),
        ..assignment(7)
    };

    assert_eq!(
        AssignmentOutcome::AlreadyExists(Box::new(assignment(7))),
        storage.create_group_assignment("g-1", 7, usurper).await?
    );

    assert_eq!(
        Some(assignment(7)),
        storage.read_group_assignment("g-1", 7).await?
    );

    Ok(())
}

/// Housekeeping removes the assignments below a generation and leaves the rest.
#[tokio::test]
async fn assignments_below_a_generation_are_swept() -> Result<()> {
    let _guard = init_tracing()?;

    let storage = DynoStore::new(CLUSTER, NODE, InMemory::new());

    for generation_id in 0..5 {
        _ = storage
            .create_group_assignment("g-1", generation_id, assignment(generation_id))
            .await?;
    }

    // Another group's assignments are not this group's to remove.
    _ = storage
        .create_group_assignment("g-2", 0, assignment(0))
        .await?;

    assert_eq!(3, storage.delete_group_assignments_before("g-1", 3).await?);

    for generation_id in 0..3 {
        assert_eq!(
            None,
            storage.read_group_assignment("g-1", generation_id).await?
        );
    }

    for generation_id in 3..5 {
        assert!(
            storage
                .read_group_assignment("g-1", generation_id)
                .await?
                .is_some()
        );
    }

    assert!(storage.read_group_assignment("g-2", 0).await?.is_some());

    // Idempotent: a second sweep of the same floor removes nothing.
    assert_eq!(0, storage.delete_group_assignments_before("g-1", 3).await?);

    Ok(())
}

/// A group id that normalises away is refused a write and reads as absent,
/// exactly as the state object's prefix is (#277). Writing one would put a
/// member document, a generation and an assignment at the root of the consumer
/// tree, where a group-id-shaped listing would then find them.
#[tokio::test]
async fn a_group_id_that_normalises_away_owns_no_documents() -> Result<()> {
    let _guard = init_tracing()?;

    let storage = DynoStore::new(CLUSTER, NODE, InMemory::new());

    for group_id in ["", "/", "///"] {
        assert!(matches!(
            storage
                .write_group_member(group_id, "m-1", member(1_000), None)
                .await,
            Err(UpdateError::Error(Error::Api(ErrorCode::InvalidGroupId)))
        ));

        assert!(matches!(
            storage
                .update_group_generation(group_id, generation(0), None)
                .await,
            Err(UpdateError::Error(Error::Api(ErrorCode::InvalidGroupId)))
        ));

        assert!(matches!(
            storage
                .create_group_assignment(group_id, 7, assignment(7))
                .await,
            Err(Error::Api(ErrorCode::InvalidGroupId))
        ));

        assert_eq!(None, storage.read_group_generation(group_id).await?);
        assert_eq!(None, storage.read_group_member(group_id, "m-1").await?);
        assert!(storage.list_group_members(group_id).await?.is_empty());
        assert_eq!(
            0,
            storage.delete_group_assignments_before(group_id, 7).await?
        );
    }

    Ok(())
}

/// The same treatment for a member id: one that contributes no path component
/// would otherwise write the group's `members` prefix as an object, which then
/// shadows the folder every member document lives in.
#[tokio::test]
async fn a_member_id_that_normalises_away_owns_no_document() -> Result<()> {
    let _guard = init_tracing()?;

    let storage = DynoStore::new(CLUSTER, NODE, InMemory::new());

    for member_id in ["", "/", "///"] {
        assert!(matches!(
            storage
                .write_group_member("g-1", member_id, member(1_000), None)
                .await,
            Err(UpdateError::Error(Error::Api(ErrorCode::InvalidGroupId)))
        ));

        assert_eq!(None, storage.read_group_member("g-1", member_id).await?);
    }

    Ok(())
}

/// `DescribeGroups` composes the decomposed objects back into the shape every
/// admin tool already reads — the generation's membership, each member's
/// subscription, and the leader's assignment.
#[tokio::test]
async fn describe_composes_the_decomposed_objects() -> Result<()> {
    let _guard = init_tracing()?;

    let storage = DynoStore::new(CLUSTER, NODE, InMemory::new());

    for member_id in ["m-1", "m-2"] {
        _ = storage
            .write_group_member(
                "g-1",
                member_id,
                MemberDoc {
                    last_contact_ms: now_ms(),
                    session_timeout_ms: 45_000,
                    join_response: JoinGroupResponseMember::default()
                        .member_id(member_id.into())
                        .metadata(Bytes::from(format!("subscription-{member_id}"))),
                    ..Default::default()
                },
                None,
            )
            .await
            .expect("member");
    }

    _ = storage
        .update_group_generation(
            "g-1",
            GenerationDoc {
                generation_id: 7,
                leader: Some("m-1".into()),
                members: BTreeMap::from([
                    ("m-1".to_owned(), MemberRef::default()),
                    ("m-2".to_owned(), MemberRef::default()),
                ]),
                session_timeout_ms: 45_000,
                ..Default::default()
            },
            None,
        )
        .await
        .expect("generation");

    // Leader elected, assignment not yet written: CompletingRebalance, never a
    // phantom Stable.
    let described = storage
        .describe_groups(Some(&["g-1".into()]), false)
        .await?;
    assert_eq!(
        Some(ConsumerGroupState::CompletingRebalance),
        described.first().and_then(state_of)
    );

    _ = storage
        .create_group_assignment("g-1", 7, assignment(7))
        .await?;

    let described = storage
        .describe_groups(Some(&["g-1".into()]), false)
        .await?;
    let detail = detail_of(described.first().expect("described")).expect("found");

    assert_eq!(
        ConsumerGroupState::Stable,
        ConsumerGroupState::from(&detail)
    );
    assert_eq!(7, detail.generation_id);
    assert_eq!(
        vec!["m-1".to_owned(), "m-2".to_owned()],
        detail.members.keys().cloned().collect::<Vec<_>>()
    );
    assert_eq!(
        Some(Bytes::from_static(b"subscription-m-2")),
        detail
            .members
            .get("m-2")
            .map(|member| member.join_response.metadata.clone())
    );

    Ok(())
}

/// A member the generation names whose document is gone — it left between the
/// two reads — is reported with empty metadata rather than dropped or failed.
///
/// The generation is what says who is a member. Dropping the member would make
/// a describe disagree with the group's own membership; failing the call would
/// turn an ordinary race into an error for every admin tool watching.
#[tokio::test]
async fn a_member_with_no_document_is_still_a_member() -> Result<()> {
    let _guard = init_tracing()?;

    let storage = DynoStore::new(CLUSTER, NODE, InMemory::new());

    _ = storage
        .update_group_generation(
            "g-1",
            GenerationDoc {
                generation_id: 1,
                leader: Some("m-1".into()),
                members: BTreeMap::from([(
                    "m-1".to_owned(),
                    MemberRef {
                        group_instance_id: Some("static-1".into()),
                    },
                )]),
                session_timeout_ms: 45_000,
                ..Default::default()
            },
            None,
        )
        .await
        .expect("generation");

    let described = storage
        .describe_groups(Some(&["g-1".into()]), false)
        .await?;
    let detail = detail_of(described.first().expect("described")).expect("found");

    let member = detail.members.get("m-1").expect("m-1 is a member");
    assert!(member.join_response.metadata.is_empty());
    assert_eq!(
        Some("static-1".to_owned()),
        member.join_response.group_instance_id
    );
    assert_eq!(None, member.last_contact);

    Ok(())
}

/// An [`ObjectStore`] whose reads fail for one prefix, the way a throttle or a
/// 5xx does for whatever it lands on.
#[derive(Clone)]
struct FailingReads {
    inner: Arc<InMemory>,
    deny: String,
}

impl Debug for FailingReads {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FailingReads").finish()
    }
}

impl Display for FailingReads {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FailingReads").finish()
    }
}

#[async_trait]
impl ObjectStore for FailingReads {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        options: PutOptions,
    ) -> Result<PutResult, object_store::Error> {
        self.inner.put_opts(location, payload, options).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        options: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>, object_store::Error> {
        self.inner.put_multipart_opts(location, options).await
    }

    async fn get_opts(
        &self,
        location: &Path,
        options: GetOptions,
    ) -> Result<GetResult, object_store::Error> {
        if location.as_ref().contains(&self.deny) {
            return Err(object_store::Error::Generic {
                store: "FailingReads",
                source: "unavailable".into(),
            });
        }

        self.inner.get_opts(location, options).await
    }

    fn delete_stream(
        &self,
        locations: futures::stream::BoxStream<'static, Result<Path, object_store::Error>>,
    ) -> futures::stream::BoxStream<'static, Result<Path, object_store::Error>> {
        self.inner.delete_stream(locations)
    }

    fn list(
        &self,
        prefix: Option<&Path>,
    ) -> futures::stream::BoxStream<'static, Result<ObjectMeta, object_store::Error>> {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&Path>,
    ) -> Result<ListResult, object_store::Error> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        options: CopyOptions,
    ) -> Result<(), object_store::Error> {
        self.inner.copy_opts(from, to, options).await
    }
}

/// A group every one of whose members has fallen silent is `Empty` — described,
/// listed and deleted — with **no request made to it in the interval** (#523).
///
/// This is the case the dead-member sweep has no answer for. Expiry is reached
/// only from `join`, `sync` and `heartbeat`, so it is driven entirely by traffic
/// from the group being expired; when the last member goes without a
/// `LeaveGroup` — a consumer stopped, redeployed or OOMKilled — there is by
/// construction nobody left to make the request that would notice. In
/// production a group held three members of a pod that had not existed for 52
/// minutes, against a 45s session, and reported `Stable 3` at every sample.
///
/// What that costs is every offset-admin operation:
/// `kafka-consumer-groups --reset-offsets`, `--delete-offsets` and `--delete`
/// all refuse a group that is not inactive, and `DeleteGroups` answers
/// `NonEmptyGroup` off this same member set. So the standard recovery for a
/// consumer wedged on a poison record — park it, skip the offset — was
/// unavailable, and unavailable in a way no client could work around: waiting
/// does not make the group inactive, and removing the members is itself an
/// admin operation on an "active" group.
///
/// The clock is frozen only in the sense that matters: nothing here touches the
/// coordinator between the writes and the reads.
#[tokio::test]
async fn a_group_whose_members_all_fell_silent_is_empty() -> Result<()> {
    let _guard = init_tracing()?;

    let storage = DynoStore::new(CLUSTER, NODE, InMemory::new());

    // Long enough ago to be past `session + session/2`, which is the silence
    // #488 gives a member before the sweep would take it.
    let lapsed = now_ms() - 10 * 45_000;

    for member_id in ["m-1", "m-2", "m-3"] {
        _ = storage
            .write_group_member("g-silent", member_id, member(lapsed), None)
            .await
            .expect("member");
    }

    _ = storage
        .update_group_generation(
            "g-silent",
            GenerationDoc {
                generation_id: 7,
                leader: Some("m-1".into()),
                members: BTreeMap::from([
                    ("m-1".to_owned(), MemberRef::default()),
                    ("m-2".to_owned(), MemberRef::default()),
                    ("m-3".to_owned(), MemberRef::default()),
                ]),
                session_timeout_ms: 45_000,
                ..Default::default()
            },
            None,
        )
        .await
        .expect("generation");

    _ = storage
        .create_group_assignment("g-silent", 7, assignment(7))
        .await?;

    // Fully formed: leader, assignment, three members. `Stable`, but for the
    // clock.
    let described = storage
        .describe_groups(Some(&["g-silent".into()]), false)
        .await?;
    let detail = detail_of(described.first().expect("described")).expect("found");

    assert!(
        detail.members.is_empty(),
        "a member silent for ten sessions is still reported: {detail:?}"
    );
    assert_eq!(ConsumerGroupState::Empty, ConsumerGroupState::from(&detail));

    // And the listing agrees, which is the property #475 is about.
    assert_eq!(
        vec![("g-silent".to_owned(), Some("Empty".to_owned()))],
        listing(&storage, None).await?
    );

    // Which is what unblocks the operator: `--delete` no longer meets
    // `NonEmptyGroup`.
    let deleted = storage
        .delete_groups(Some(&["g-silent".to_owned()]))
        .await?;

    assert_eq!(1, deleted.len());
    assert_eq!(i16::from(ErrorCode::None), deleted[0].error_code);

    Ok(())
}

/// One live member is enough: the group is still its whole self.
///
/// The verdict is per member and is the sweep's own, so a straggler is dropped
/// from the report while the members that are talking to the broker keep their
/// subscriptions, their assignment and the group's state. The failure this
/// guards is the mirror of #523 — a read path that condemned a group because
/// *some* of it had lapsed would take a live consumer's group out from under it
/// the moment an operator ran `--delete`.
#[tokio::test]
async fn a_live_member_keeps_the_group() -> Result<()> {
    let _guard = init_tracing()?;

    let storage = DynoStore::new(CLUSTER, NODE, InMemory::new());

    for (member_id, last_contact_ms) in [("m-1", now_ms()), ("m-2", now_ms() - 10 * 45_000)] {
        _ = storage
            .write_group_member("g-mixed", member_id, member(last_contact_ms), None)
            .await
            .expect("member");
    }

    _ = storage
        .update_group_generation(
            "g-mixed",
            GenerationDoc {
                generation_id: 3,
                leader: Some("m-1".into()),
                members: BTreeMap::from([
                    ("m-1".to_owned(), MemberRef::default()),
                    ("m-2".to_owned(), MemberRef::default()),
                ]),
                session_timeout_ms: 45_000,
                ..Default::default()
            },
            None,
        )
        .await
        .expect("generation");

    _ = storage
        .create_group_assignment("g-mixed", 3, assignment(3))
        .await?;

    let described = storage
        .describe_groups(Some(&["g-mixed".into()]), false)
        .await?;
    let detail = detail_of(described.first().expect("described")).expect("found");

    assert_eq!(
        vec!["m-1".to_owned()],
        detail.members.keys().cloned().collect::<Vec<_>>(),
        "only the lapsed member goes: {detail:?}"
    );
    assert_eq!(
        ConsumerGroupState::Stable,
        ConsumerGroupState::from(&detail)
    );

    assert_eq!(
        vec![("g-mixed".to_owned(), Some("Stable".to_owned()))],
        listing(&storage, None).await?
    );

    let deleted = storage.delete_groups(Some(&["g-mixed".to_owned()])).await?;
    assert_eq!(
        Some(i16::from(ErrorCode::NonEmptyGroup)),
        deleted.first().map(|result| result.error_code),
        "a group with a live member must not be deletable",
    );

    Ok(())
}

/// A member document that cannot be read leaves its group alone.
///
/// Not knowing is not a verdict — the same rule the rest of the group path
/// takes (#445) — and here it is load-bearing twice over: the describe feeds
/// `delete_groups`, so a throttle that made a live group look empty would let
/// an operator delete it, and the listing must not disagree with the describe
/// about the same group (#475). Both paths therefore count an unreadable
/// document as a live member.
#[tokio::test]
async fn an_unreadable_member_document_is_not_a_lapsed_one() -> Result<()> {
    let _guard = init_tracing()?;

    let storage = DynoStore::new(
        CLUSTER,
        NODE,
        FailingReads {
            inner: Arc::new(InMemory::new()),
            deny: "/members/".into(),
        },
    );

    _ = storage
        .write_group_member("g-unreadable", "m-1", member(now_ms() - 10 * 45_000), None)
        .await
        .expect("member");

    _ = storage
        .update_group_generation(
            "g-unreadable",
            GenerationDoc {
                generation_id: 1,
                leader: Some("m-1".into()),
                members: BTreeMap::from([("m-1".to_owned(), MemberRef::default())]),
                session_timeout_ms: 45_000,
                ..Default::default()
            },
            None,
        )
        .await
        .expect("generation");

    _ = storage
        .create_group_assignment("g-unreadable", 1, assignment(1))
        .await?;

    // The document says lapsed, but nothing here got to read it.
    let described = storage
        .describe_groups(Some(&["g-unreadable".into()]), false)
        .await?;
    let detail = detail_of(described.first().expect("described")).expect("found");

    assert_eq!(
        vec!["m-1".to_owned()],
        detail.members.keys().cloned().collect::<Vec<_>>(),
        "an unread document must not condemn its member: {detail:?}"
    );

    assert_eq!(
        vec![("g-unreadable".to_owned(), Some("Stable".to_owned()))],
        listing(&storage, None).await?
    );

    Ok(())
}

/// A leftover `{group}.json` describes as an **empty group**, not as whatever
/// it says.
///
/// The read used to fall back to it *for its contents*, which cost a 404 on the
/// describe path of every group in the cluster forever and, once the cutover had
/// happened, paid that to answer with something *less* true: the object records
/// a membership that the quiesce made vacuous, and nothing rewrites it again.
/// Empty is both the honest answer and the cheap one. The object is not deleted
/// here — `delete_groups` takes it with the group and expiry reaps it on its own.
///
/// It IS consulted for existence, and only when there is no generation (#445):
/// that is the one case where the answer would otherwise be `Dead`, and a group
/// that is there must not be reported as never having existed — least of all
/// while `delete_groups` still deletes it.
#[tokio::test]
async fn a_legacy_leftover_describes_as_an_empty_group() -> Result<()> {
    let _guard = init_tracing()?;

    let bucket = InMemory::new();
    let storage = DynoStore::new(CLUSTER, NODE, bucket.clone());

    seed_legacy_group(&bucket, CLUSTER, "g-legacy").await?;

    let described = storage
        .describe_groups(Some(&["g-legacy".into()]), false)
        .await?;

    let detail = detail_of(described.first().expect("described")).expect("described");

    assert!(detail.members.is_empty(), "{detail:?}");
    assert_eq!(ConsumerGroupState::Empty, ConsumerGroupState::from(&detail));

    assert!(
        legacy_group_exists(&bucket, CLUSTER, "g-legacy").await,
        "describing must not delete anything"
    );

    Ok(())
}

/// `ListGroups` finds a group by anything it owns, and the state filter is real.
///
/// A group with state but no committed offsets used to be omitted from its own
/// cluster's listing — the listing only read common prefixes, and a group only
/// has one once it commits.
#[tokio::test]
async fn groups_are_listed_by_anything_they_own() -> Result<()> {
    let _guard = init_tracing()?;

    let bucket = InMemory::new();
    let storage = DynoStore::new(CLUSTER, NODE, bucket.clone());

    // Decomposed, with a leader and no assignment: CompletingRebalance.
    _ = storage
        .update_group_generation(
            "g-rebalancing",
            GenerationDoc {
                generation_id: 1,
                leader: Some("m-1".into()),
                members: BTreeMap::from([("m-1".to_owned(), MemberRef::default())]),
                session_timeout_ms: 45_000,
                ..Default::default()
            },
            None,
        )
        .await
        .expect("generation");

    // Decomposed and empty.
    _ = storage
        .update_group_generation(
            "g-empty",
            GenerationDoc {
                session_timeout_ms: 45_000,
                ..Default::default()
            },
            None,
        )
        .await
        .expect("generation");

    // Decomposed, with a leader and the assignment of that generation: Stable.
    _ = storage
        .update_group_generation(
            "g-stable",
            GenerationDoc {
                generation_id: 7,
                leader: Some("m-1".into()),
                members: BTreeMap::from([("m-1".to_owned(), MemberRef::default())]),
                session_timeout_ms: 45_000,
                ..Default::default()
            },
            None,
        )
        .await
        .expect("generation");

    _ = storage
        .create_group_assignment("g-stable", 7, assignment(7))
        .await?;

    // A leftover `{group}.json`, which owns a listed name and nothing this
    // binary can describe.
    seed_legacy_group(&bucket, CLUSTER, "g-legacy").await?;

    // Every group, with the state it is actually in — the unfiltered listing
    // reported `Unknown` for all of them, which is the field admin tooling
    // filters on client side (#475).
    //
    // The leftover is `Empty`, the same answer a describe gives it: it owns an
    // object under the root, so it is there, and nobody is in it.
    assert_eq!(
        vec![
            ("g-empty".to_owned(), Some("Empty".to_owned())),
            ("g-legacy".to_owned(), Some("Empty".to_owned())),
            (
                "g-rebalancing".to_owned(),
                Some("CompletingRebalance".to_owned())
            ),
            ("g-stable".to_owned(), Some("Stable".to_owned())),
        ],
        listing(&storage, None).await?
    );

    // An empty filter is not a filter, it is the absence of one — and it is
    // what every client sends for an unfiltered list (#475).
    assert_eq!(
        listing(&storage, None).await?,
        listing(&storage, Some(&[])).await?
    );

    // Two states named, and each group answers to the one it is in.
    assert_eq!(
        vec![
            (
                "g-rebalancing".to_owned(),
                Some("CompletingRebalance".to_owned())
            ),
            ("g-stable".to_owned(), Some("Stable".to_owned())),
        ],
        listing(
            &storage,
            Some(&["CompletingRebalance".into(), "Stable".into()])
        )
        .await?
    );

    assert_eq!(
        vec![
            ("g-empty".to_owned(), Some("Empty".to_owned())),
            ("g-legacy".to_owned(), Some("Empty".to_owned())),
        ],
        listing(&storage, Some(&["Empty".into()])).await?
    );

    // `Unknown` is a group this replica could not read, and every one of these
    // read.
    assert_eq!(
        Vec::<(String, Option<String>)>::new(),
        listing(&storage, Some(&["Unknown".into()])).await?
    );

    Ok(())
}

/// A group that committed an offset and never joined is listed, in the state a
/// describe of it reports (#475).
///
/// This is the population the request exists to manage: monitoring finds idle
/// groups by enumerating them, and a group holding offsets with no live member
/// is the one it is looking for. Listing said it was not there while a describe
/// of the same id, on the same broker, said `Empty` with no members.
#[tokio::test]
async fn a_group_that_only_committed_is_listed_as_empty() -> Result<()> {
    let _guard = init_tracing()?;

    let storage = DynoStore::new(CLUSTER, NODE, InMemory::new());

    _ = storage
        .create_topic(
            CreatableTopic::default()
                .name("t-1".into())
                .num_partitions(1)
                .replication_factor(1)
                .assignments(Some([].into()))
                .configs(Some([].into())),
            false,
        )
        .await?;

    let topition = Topition::new("t-1", 0);

    for (_, error_code) in storage
        .offset_commit(
            "g-committed",
            None,
            &[(
                topition.clone(),
                OffsetCommitRequest::default().offset(1_234),
            )],
        )
        .await?
    {
        assert_eq!(ErrorCode::None, error_code);
    }

    let described = storage
        .describe_groups(Some(&["g-committed".into()]), false)
        .await?;

    assert_eq!(
        Some(ConsumerGroupState::Empty),
        state_of(described.first().expect("described"))
    );

    // Unfiltered, as `listConsumerGroups()` asks for it...
    let expected = vec![("g-committed".to_owned(), Some("Empty".to_owned()))];

    assert_eq!(expected, listing(&storage, None).await?);

    // ...as every client actually sends it...
    assert_eq!(expected, listing(&storage, Some(&[])).await?);

    // ...and as the tooling that wants exactly this group asks for it.
    assert_eq!(expected, listing(&storage, Some(&["Empty".into()])).await?);

    // Its offsets are still there to be read off the id the listing gave back.
    assert_eq!(
        Some(1_234),
        storage
            .offset_fetch(
                Some("g-committed"),
                std::slice::from_ref(&topition),
                Some(false)
            )
            .await?
            .get(&topition)
            .map(|committed| committed.offset)
    );

    Ok(())
}

/// Deleting a group removes everything it owns, and a group that existed only
/// in the decomposed layout is not reported as never having existed.
#[tokio::test]
async fn deleting_a_decomposed_group_removes_all_of_it() -> Result<()> {
    let _guard = init_tracing()?;

    let storage = DynoStore::new(CLUSTER, NODE, InMemory::new());

    _ = storage
        .write_group_member("g-1", "m-1", member(1_000), None)
        .await
        .expect("member");

    _ = storage
        .update_group_generation("g-1", generation(7), None)
        .await
        .expect("generation");

    _ = storage
        .create_group_assignment("g-1", 7, assignment(7))
        .await?;

    let deleted = storage.delete_groups(Some(&["g-1".into()])).await?;

    // Keyed on the legacy object alone this answered GroupIdNotFound for a
    // group it had just deleted.
    assert_eq!(
        vec![i16::from(ErrorCode::None)],
        deleted
            .iter()
            .map(|result| result.error_code)
            .collect::<Vec<_>>()
    );

    assert_eq!(None, storage.read_group_generation("g-1").await?);
    assert_eq!(None, storage.read_group_assignment("g-1", 7).await?);
    assert!(storage.list_group_members("g-1").await?.is_empty());
    assert!(storage.list_groups(None).await?.is_empty());

    // Deliberately not asserted here: what deleting a group that owns nothing
    // reports. `InMemory` answers `Ok` to deleting a key that is not there and
    // S3 answers `404`, so the `GroupIdNotFound` arm reads differently on the
    // two stores — a store divergence, which belongs in the conditional-put
    // conformance target where both are exercised, not in a layout test that
    // only ever sees one of them.

    Ok(())
}

/// The startup assertion (#359): a cluster that has never held a layout gets
/// this one claimed, and every later start agrees with what is there.
#[tokio::test]
async fn a_cluster_with_no_layout_has_this_one_claimed() -> Result<()> {
    let _guard = init_tracing()?;

    let bucket = InMemory::new();
    let location = Path::from(format!("clusters/{CLUSTER}/schema/groups.json"));

    // Nothing has claimed it yet.
    assert!(bucket.get(&location).await.is_err());

    DynoStore::new(CLUSTER, NODE, bucket.clone())
        .assert_group_schema()
        .await?;

    let claimed: GroupSchema = serde_json::from_slice(
        &bucket
            .get(&location)
            .await
            .expect("claimed")
            .bytes()
            .await
            .expect("bytes"),
    )?;

    assert_eq!(GROUP_SCHEMA_VERSION, claimed.version);

    // Every later start — including a second replica coming up beside the
    // first, which is why the claim is create-only — agrees rather than
    // re-claiming.
    for _ in 0..3 {
        DynoStore::new(CLUSTER, NODE, bucket.clone())
            .assert_group_schema()
            .await?;
    }

    Ok(())
}

/// A cluster whose groups are in a layout this binary does not write must stop
/// it starting.
///
/// It cannot prevent the mixed fleet it exists for — an old binary never reads
/// this object — but it is what makes a *rolled-back-then-forward* cluster fail
/// loudly instead of having two layouts written into it.
#[tokio::test]
async fn a_cluster_in_another_layout_refuses_to_start() -> Result<()> {
    let _guard = init_tracing()?;

    let bucket = InMemory::new();
    let location = Path::from(format!("clusters/{CLUSTER}/schema/groups.json"));

    for version in [GROUP_SCHEMA_VERSION - 1, GROUP_SCHEMA_VERSION + 1] {
        _ = bucket
            .put(
                &location,
                serde_json::to_vec(&GroupSchema { version })?.into(),
            )
            .await
            .expect("seed a layout");

        assert!(
            DynoStore::new(CLUSTER, NODE, bucket.clone())
                .assert_group_schema()
                .await
                .is_err(),
            "a binary writing layout {GROUP_SCHEMA_VERSION} must refuse a cluster in {version}",
        );
    }

    Ok(())
}

/// ACLs live in the object store, not in the process that applied them (#363).
///
/// The property that makes them worth having on a stateless fleet: a replica
/// that did not apply a rule enforces it, and a restart does not lose it. Two
/// `DynoStore`s over one bucket is what stands in for that here — the same
/// shape the cutover and the multi-writer tests use — because a
/// `StorageContainer` over `memory://` builds its *own* bucket, so sharing one
/// through that API would be sharing a process rather than a store.
#[tokio::test]
async fn acls_are_readable_by_a_replica_that_did_not_apply_them() -> Result<()> {
    let _guard = init_tracing()?;

    let bucket = InMemory::new();

    let applied = DynoStore::new(CLUSTER, NODE, bucket.clone());
    let other = DynoStore::new(CLUSTER, NODE + 1, bucket.clone());

    let everything = AclFilter {
        resource_type: acl::Resource::Any,
        pattern: resource::Pattern::Any,
        operation: acl::Operation::Any,
        permission: acl::Permission::Any,
        ..Default::default()
    };

    assert!(
        other.describe_acls(&everything).await?.is_empty(),
        "a cluster with no ACLs has none",
    );

    let binding = AclBinding {
        resource_type: acl::Resource::Topic,
        resource_name: "tenant-a.".into(),
        pattern: resource::Pattern::Prefixed,
        principal: "User:alice".into(),
        host: WILDCARD_HOST.into(),
        operation: acl::Operation::Read,
        permission: acl::Permission::Allow,
    };

    assert_eq!(
        vec![ErrorCode::None],
        applied.create_acls(std::slice::from_ref(&binding)).await?,
    );

    assert_eq!(
        vec![binding.clone()],
        other.describe_acls(&everything).await?,
        "a replica that did not apply the rule must read it",
    );

    // And a delete from the other replica is seen by the first: one object,
    // one CAS, whoever writes it.
    assert_eq!(
        vec![vec![binding]],
        other.delete_acls(std::slice::from_ref(&everything)).await?,
    );

    assert!(applied.describe_acls(&everything).await?.is_empty());

    Ok(())
}

/// An [`ObjectStore`] that reaps a document the instant a conditional write
/// loses the CAS for it — the interleaving of #431, made deterministic.
///
/// On the fleet the two halves come from different callers: a `JoinGroup` loses
/// the CAS on a member document while the session sweep deletes that member for
/// a lapsed session, or a `SyncGroup`'s assignment create loses while
/// `delete_group_assignments_before` sweeps the generation it was for. Here one
/// store does both, so the window is not a matter of timing.
struct ReapsWhatTheCasLosesTo {
    inner: InMemory,
    reaped: Arc<AtomicUsize>,
}

impl ReapsWhatTheCasLosesTo {
    fn new(reaped: Arc<AtomicUsize>) -> Self {
        Self {
            inner: InMemory::new(),
            reaped,
        }
    }
}

impl Debug for ReapsWhatTheCasLosesTo {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ReapsWhatTheCasLosesTo").finish()
    }
}

impl Display for ReapsWhatTheCasLosesTo {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ReapsWhatTheCasLosesTo").finish()
    }
}

#[async_trait]
impl ObjectStore for ReapsWhatTheCasLosesTo {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        options: PutOptions,
    ) -> Result<PutResult, object_store::Error> {
        let outcome = self.inner.put_opts(location, payload, options).await;

        // The loser is about to re-read the winner's value. Delete it first —
        // which is what the sweep running concurrently amounts to.
        if matches!(
            outcome,
            Err(object_store::Error::Precondition { .. }
                | object_store::Error::AlreadyExists { .. })
        ) {
            _ = self.reaped.fetch_add(1, Ordering::SeqCst);
            self.inner.delete(location).await?;
        }

        outcome
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        options: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>, object_store::Error> {
        self.inner.put_multipart_opts(location, options).await
    }

    async fn get_opts(
        &self,
        location: &Path,
        options: GetOptions,
    ) -> Result<GetResult, object_store::Error> {
        self.inner.get_opts(location, options).await
    }

    fn delete_stream(
        &self,
        locations: futures::stream::BoxStream<'static, Result<Path, object_store::Error>>,
    ) -> futures::stream::BoxStream<'static, Result<Path, object_store::Error>> {
        self.inner.delete_stream(locations)
    }

    fn list(
        &self,
        prefix: Option<&Path>,
    ) -> futures::stream::BoxStream<'static, Result<ObjectMeta, object_store::Error>> {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&Path>,
    ) -> Result<ListResult, object_store::Error> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        options: CopyOptions,
    ) -> Result<(), object_store::Error> {
        self.inner.copy_opts(from, to, options).await
    }
}

/// The `Precondition` arm: a member write loses on a spent version, and the
/// document is gone by the time the winner's value is read back (#431).
///
/// The re-read used to be a bare `?`, so a 404 there propagated as
/// `Error::ObjectStore(NotFound)`. That is not `Outdated`, so no retry loop
/// absorbed it, and not `Severity::Expected`, so the boundary classified it
/// `Failure` and the connection ended with **no response written** — a Kafka
/// client cannot retry an error code it never received. ~17/h on five of ten
/// replicas.
#[tokio::test]
async fn a_member_write_that_loses_to_a_document_then_reaped_answers_vanished() -> Result<()> {
    let _guard = init_tracing()?;

    let storage = DynoStore::new(CLUSTER, NODE, InMemory::new());

    let first = storage
        .write_group_member("g-1", "m-1", member(1_000), None)
        .await
        .expect("create");

    // Spend `first`, so the next write with it must lose.
    _ = storage
        .write_group_member("g-1", "m-1", member(2_000).bumped(), Some(first.clone()))
        .await
        .expect("cas");

    // The sweep reclaims the member for a lapsed session.
    storage.delete_group_member("g-1", "m-1").await?;

    match storage
        .write_group_member("g-1", "m-1", member(3_000), Some(first))
        .await
    {
        Err(UpdateError::Vanished) => (),
        otherwise => panic!("a CAS lost to a reaped document must answer Vanished: {otherwise:?}"),
    }

    // And the caller's next attempt succeeds as a create, which is what
    // re-applying onto "there is no value" means.
    _ = storage
        .write_group_member("g-1", "m-1", member(4_000), None)
        .await
        .expect("re-create");

    Ok(())
}

/// The `AlreadyExists` arm, and the interleaving driven directly: a create loses
/// the key race, and the winner's document is deleted before the loser can read
/// it back.
///
/// This is the half that cannot be built by deleting first — a `PutMode::Create`
/// against a missing object *succeeds*. The object has to be there when the PUT
/// runs and gone when the GET does, which is what `ReapsWhatTheCasLosesTo` makes
/// deterministic.
#[tokio::test]
async fn a_create_that_loses_to_a_document_then_reaped_answers_the_caller() -> Result<()> {
    let _guard = init_tracing()?;

    let reaped = Arc::new(AtomicUsize::new(0));
    let storage = DynoStore::new(CLUSTER, NODE, ReapsWhatTheCasLosesTo::new(reaped.clone()));

    // The winner writes the generation's assignment.
    assert!(matches!(
        storage
            .create_group_assignment("g-1", 7, assignment(7))
            .await?,
        AssignmentOutcome::Created(_)
    ));

    // The loser's create races the sweep. It must be *answered* — with a
    // retriable code the client can act on — rather than propagating a 404 that
    // costs the connection.
    match storage
        .create_group_assignment("g-1", 7, assignment(7))
        .await
    {
        Err(Error::Api(ErrorCode::RebalanceInProgress)) => (),
        otherwise => panic!("a swept assignment must answer retriably: {otherwise:?}"),
    }

    assert_eq!(1, reaped.load(Ordering::SeqCst), "the interleaving ran");

    Ok(())
}

/// A generation update that loses to a document then reaped is answered too, and
/// with the variant rather than a raw `NotFound`.
///
/// The generation is the document a `JoinGroup` and the session sweep contend
/// on most, and it is the one whose 404 was seen in production.
#[tokio::test]
async fn a_generation_update_that_loses_to_a_reaped_document_answers_vanished() -> Result<()> {
    let _guard = init_tracing()?;

    let storage = DynoStore::new(CLUSTER, NODE, InMemory::new());

    let first = storage
        .update_group_generation("g-1", generation(0), None)
        .await
        .expect("create");

    _ = storage
        .update_group_generation("g-1", generation(1).bumped(), Some(first.clone()))
        .await
        .expect("cas");

    _ = storage.delete_groups(Some(&[String::from("g-1")])).await?;

    match storage
        .update_group_generation("g-1", generation(2), Some(first))
        .await
    {
        Err(UpdateError::Vanished) => Ok(()),
        otherwise => {
            panic!("a CAS lost to a deleted generation must answer Vanished: {otherwise:?}")
        }
    }
}
