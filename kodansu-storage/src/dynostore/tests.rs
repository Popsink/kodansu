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

use object_store::{ObjectStoreExt, PutPayload, memory::InMemory, path::Path};

use bytes::Bytes;
use kodansu_sans_io::{
    OpType,
    incremental_alter_configs_request::AlterableConfig,
    record::{Record, deflated, inflated},
};

use crate::{Error, Result, Topition};

use super::{DynoStore, ServedEnd, Watermark};

mod azure_suffix;
mod compact_refusal;
mod compact_segments;
mod compacted_region_reads;
mod compaction_claim;
mod compaction_claim_tail;
mod compaction_cursor;
mod compaction_race;
mod compaction_run_size;
mod compaction_throughput;
mod conditional_put_probe;
mod consumer_liveness;
mod corrupt_region;
mod delete_fan_out;
mod delete_groups;
mod divergent_batch;
mod divergent_overlap;
mod fenced_overlap;
mod fetch_read_concurrency;
mod flush_conflict;
mod flush_queue;
mod gcs;
mod gcs_generation;
mod gcs_retry;
mod ghost_originals;
mod group_describe;
mod group_documents;
mod group_expiry;
mod group_offsets;
mod hot_prefix_scheduling;
mod idempotent;
mod index_reconcile;
mod latency;
mod list_offset_forwarding;
mod maintenance_scheduling;
mod meta_growth;
mod metadata_visibility;
mod offset_assignment;
mod offset_commit;
mod pipelined_admission;
mod prefix_coalesce;
mod prefix_shape;
mod quarantine_segment;
mod reachable_panics;
mod retention_order;
mod retention_routing;
mod retention_scope;
mod retired_prefix;
mod scaling;
mod scram_credentials;
mod segment;
mod segment_create;
mod short_region;
mod stale_out_of_range;
mod substream_identity;
mod sweep_watch;
mod topic_churn;
mod txn_overlap;
mod vanished_footer;
mod watermark_hint;

/// A batch whose records carry `timestamps`, one record each, in offset order
/// (#577).
///
/// [`batch_at`] stamps the batch and leaves every record on the batch's own
/// base, which is all whole-segment retention needs to see. Resolving a
/// timestamp to a *record* needs the records to differ from each other.
pub(crate) fn batch_stamped(timestamps: &[i64]) -> Result<deflated::Batch> {
    let base = timestamps.first().copied().unwrap_or_default();

    timestamps
        .iter()
        .enumerate()
        .fold(inflated::Batch::builder(), |builder, (n, timestamp)| {
            builder.record(
                Record::builder()
                    .offset_delta(n as i32)
                    .timestamp_delta(timestamp - base)
                    .value(Some(Bytes::copy_from_slice(
                        format!("record-{n}").as_bytes(),
                    ))),
            )
        })
        .last_offset_delta(timestamps.len() as i32 - 1)
        .base_timestamp(base)
        .max_timestamp(timestamps.iter().copied().max().unwrap_or(base))
        .build()
        .and_then(deflated::Batch::try_from)
        .map_err(Into::into)
}

/// Write a legacy `{group}.json` — the single group object the #359 cutover
/// left behind.
///
/// Through the bucket, because the storage trait no longer has a method for it:
/// nothing writes this object any more, and what these tests are about is what
/// happens to one that is already there. Seeding it through an API that no
/// longer exists would have meant keeping the API for the tests.
pub(crate) async fn seed_legacy_group(
    bucket: &InMemory,
    cluster: &str,
    group_id: &str,
) -> Result<()> {
    _ = bucket
        .put(
            &Path::from(format!(
                "clusters/{cluster}/groups/consumers/{group_id}.json"
            )),
            PutPayload::from(serde_json::to_vec(&crate::GroupDetail::default())?),
        )
        .await?;

    Ok(())
}

/// Whether a legacy `{group}.json` is still there.
pub(crate) async fn legacy_group_exists(bucket: &InMemory, cluster: &str, group_id: &str) -> bool {
    bucket
        .get(&Path::from(format!(
            "clusters/{cluster}/groups/consumers/{group_id}.json"
        )))
        .await
        .is_ok()
}

/// Loads `.env`, then logs this test at `debug` for this crate, on top of
/// `RUST_LOG`, into `../logs/<package>/<thread>.log`: one file per test.
/// Set `name` on an existing topic, as an `IncrementalAlterConfigs` does, and
/// have this store's topic index see it at once.
pub(crate) async fn set_config(
    store: &DynoStore,
    topic: &str,
    name: &str,
    value: &str,
) -> Result<()> {
    store
        .topic_meta(topic)?
        .with_mut(&store.object_store, |metadata| {
            metadata.alter_configs(&[AlterableConfig::default()
                .name(name.into())
                .config_operation(OpType::Set.into())
                .value(Some(value.into()))])
        })
        .await?;
    store.invalidate_topic_index();

    Ok(())
}

pub(crate) fn init_tracing() -> Result<tracing::subscriber::DefaultGuard, Error> {
    _ = dotenv::dotenv();
    let directive = format!("{}=debug", env!("CARGO_CRATE_NAME")).parse()?;
    let filter = tracing_subscriber::EnvFilter::from_default_env().add_directive(directive);

    let unnamed = || Error::Message(String::from("unnamed thread"));
    let current = std::thread::current();
    let test = current.name().ok_or_else(unnamed)?;
    let log = std::fs::File::create(format!("../logs/{}/{test}.log", env!("CARGO_PKG_NAME")))?;

    let subscriber = tracing_subscriber::fmt().with_level(true);
    let subscriber = subscriber.with_line_number(true).with_thread_names(false);
    let subscriber = subscriber.with_env_filter(filter);
    let subscriber = subscriber.with_writer(std::sync::Arc::new(log));
    Ok(tracing::subscriber::set_default(subscriber.finish()))
}

/// `BTreeMap::range` from a key not in the map starts at the next one, the
/// lookup the offset index relies on.
#[test]
fn a_range_from_an_absent_key_starts_at_the_next() {
    let keyed = std::collections::BTreeMap::from([(3, "a"), (5, "b"), (8, "c")]);
    let first_from = |start| keyed.range(start..).next();
    let firsts = (first_from(2), first_from(4), first_from(9));
    assert_eq!((Some((&3, &"a")), Some((&5, &"b")), None), firsts);
}

/// A bound as the stored JSON carried it before the map was added.
type Bound = Option<i64>;

/// Timestamps by offset: the field added after documents without it shipped.
type Stamps = std::collections::BTreeMap<i64, i64>;

/// JSON written without a since-added optional field still reads, with that
/// field absent.
#[test]
fn an_added_optional_field_reads_from_older_json() -> Result<()> {
    #[derive(serde::Serialize)]
    struct Before {
        low: Bound,
        high: Bound,
    }

    #[derive(serde::Deserialize)]
    struct After {
        low: Bound,
        high: Bound,
        timestamps: Option<Stamps>,
    }

    let (low, high) = (Some(6), Some(66));
    let older = serde_json::to_string(&Before { low, high })?;
    let read: After = serde_json::from_str(&older)?;
    assert_eq!((low, high, None), (read.low, read.high, read.timestamps));
    Ok(())
}

/// `watermark.json` is round-tripped through `OptiCon::with_mut` on the
/// maintainer path every maintenance interval (`expire_prefix_segments`
/// persists `high`, `delete_records_before` the truncation floor), so a binary
/// whose [`Watermark`] does not model a field would silently erase it on
/// that round-trip: during a rolling deploy, an old maintainer would drop
/// what a newer process had just written. For the truncation floor (#176)
/// that erasure would resurrect records a user deleted — which is why the
/// `#[serde(flatten)]` catch-all had to be fleet-wide **before** the field
/// carried meaning. This pins the mechanism: keys seeded into the raw object
/// survive a `with_mut` that touches `high` — `truncate`, now a modeled
/// field, and `future`, standing in for whatever comes after #176 — and a
/// watermark with no extra fields still serialises byte-identically to the
/// pre-catch-all layout (`truncate` is `skip_serializing_if`), so the change
/// does not rewrite every existing object on first touch.
///
/// Since #180 it also pins that removal's migration guarantee: `low` is no longer a
/// modeled field, so an object written before it was dropped carries `"low"` as an
/// unknown key — and the catch-all is what keeps that key intact instead of erasing
/// it, which is why dropping the field needed no data migration.
#[tokio::test]
async fn watermark_with_mut_preserves_unknown_fields() -> Result<(), Error> {
    let _guard = init_tracing()?;

    // Byte identity first: an empty catch-all map must flatten to nothing,
    // and an absent truncation floor must serialise to nothing (#176) — a
    // fleet with no floors must not have every watermark object rewritten
    // with a `"truncate":null` key (etag churn across the whole cost plane).
    assert_eq!(
        r#"{"high":5}"#,
        serde_json::to_string(&Watermark {
            high: Some(5),
            ..Default::default()
        })?
    );

    // A held floor serialises as the named field, after `high`.
    assert_eq!(
        r#"{"high":5,"truncate":3}"#,
        serde_json::to_string(&Watermark {
            high: Some(5),
            truncate: Some(3),
            ..Default::default()
        })?
    );

    // Seed the raw object with the truncation floor plus a key this binary
    // does not model, exactly as a newer release would have written them.
    let bucket = InMemory::new();
    let topition = Topition::new("unknown-fields", 0);
    let path = Path::from(format!(
        "clusters/tansu/topics/{}/partitions/{:0>10}/watermark.json",
        topition.topic, topition.partition,
    ));
    _ = bucket
        .put(
            &path,
            PutPayload::from_static(br#"{"low":null,"high":5,"truncate":42,"future":17}"#),
        )
        .await?;

    let storage = DynoStore::new("tansu", 111, bucket.clone());
    storage
        .watermark(&topition)?
        .with_mut(&storage.object_store, |watermark| {
            watermark.high = Some(7);
            Ok(())
        })
        .await?;

    // Read the raw bytes back from the bucket, bypassing the store: the
    // mutation must have landed and both extra keys must have survived it
    // with their values intact.
    let raw = bucket.get(&path).await?.bytes().await?;
    let object = serde_json::from_slice::<serde_json::Value>(&raw)?;
    assert_eq!(Some(7), object["high"].as_i64());
    assert_eq!(Some(42), object["truncate"].as_i64());
    assert_eq!(Some(17), object["future"].as_i64());
    // The historic `low` is one of those unknown keys now (#180): present, and
    // preserved rather than erased.
    assert!(
        object.get("low").is_some(),
        "a pre-#180 object's `low` must survive the round-trip"
    );

    Ok(())
}

/// A `watermark.json` carrying a truncation floor — written by a #176-aware
/// pod, possibly round-tripped through a beta.23 pod's catch-all in between —
/// deserialises into the **named** `truncate` field (serde routes a named key
/// to the field, never to the `#[serde(flatten)]` catch-all).
///
/// Byte identity holds for the fields this binary models. It does **not** hold for
/// an object still carrying the `low` that #180 dropped: an unmodeled key lands in
/// the catch-all, which serialises after the named fields, so the key moves to the
/// end. The value survives — that is the guarantee that made dropping the field
/// safe — but the bytes are reordered, so such an object gets one rewrite the next
/// time something else on it changes. Bounded: `watermark.json` is only written when
/// a floor or a high watermark actually moves, never on a read.
#[test]
fn watermark_truncate_round_trips_as_a_named_field() -> Result<()> {
    let raw = r#"{"low":null,"high":5,"truncate":42}"#;

    let watermark = serde_json::from_str::<Watermark>(raw)?;
    assert_eq!(Some(42), watermark.truncate);
    // `truncate` is modeled so it does not land in the catch-all; `low` is not
    // modeled any more (#180) so it does, which is what preserves it.
    assert_eq!(
        vec!["low"],
        watermark.rest.keys().collect::<Vec<_>>(),
        "only the dropped `low` may land in rest"
    );

    // Same content, `low` relocated to the end by the catch-all (#180).
    assert_eq!(
        r#"{"high":5,"truncate":42,"low":null}"#,
        serde_json::to_string(&watermark)?
    );

    Ok(())
}

/// The served-end certification (#290) follows the `truncate` discipline
/// (#176/#182): absent it serialises to nothing — no watermark object is
/// rewritten on first touch — and present it is one named nested object, so
/// the `{end, at_high}` pair can never be split by a partial rewrite. An old
/// binary round-trips it whole through the `#[serde(flatten)]` catch-all
/// (pinned by `watermark_with_mut_preserves_unknown_fields`' `future` key),
/// and if that binary's own expiry moves `high`, the stale pair is ignored by
/// the honor condition (`at_high == high`), never misread.
#[test]
fn watermark_served_end_round_trips_as_a_named_field() -> Result<()> {
    // Absent: byte-identical to the pre-#290 layout.
    assert_eq!(
        r#"{"high":5}"#,
        serde_json::to_string(&Watermark {
            high: Some(5),
            ..Default::default()
        })?
    );

    // Present: one nested object.
    let raw = r#"{"high":5,"served":{"end":2,"at_high":5}}"#;
    assert_eq!(
        raw,
        serde_json::to_string(&Watermark {
            high: Some(5),
            served: Some(ServedEnd { end: 2, at_high: 5 }),
            ..Default::default()
        })?
    );

    // A named key routes to the field, not the catch-all.
    let watermark = serde_json::from_str::<Watermark>(raw)?;
    assert_eq!(Some(ServedEnd { end: 2, at_high: 5 }), watermark.served);
    assert!(watermark.rest.is_empty());

    Ok(())
}
