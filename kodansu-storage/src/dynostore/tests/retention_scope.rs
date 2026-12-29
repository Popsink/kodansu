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

//! One retain-forever topic must not hold its whole prefix (DEV-1128).
//!
//! Retention used to apply the longest `retention.ms` of a prefix to every
//! segment in it, so a connector's retain-forever schema history kept every
//! data segment beside it: 73% of a production cluster's segments. These tests
//! pin that each topic is held to its own retention under
//! `retention_scope=topic`, that a slice outliving its segment is carved out
//! rather than blocking the prefix or being lost, and that nothing changes
//! under the default until that is asked for.

use std::{
    collections::{BTreeMap, BTreeSet},
    time::Duration,
};

use bytes::Bytes;
use futures::TryStreamExt as _;
use kodansu_sans_io::{
    ErrorCode, IsolationLevel,
    create_topics_request::{CreatableTopic, CreatableTopicConfig},
    record::{Record, deflated, inflated},
};
use object_store::{ObjectStore as _, ObjectStoreExt as _, memory::InMemory, path::Path};
use rand::{RngExt as _, SeedableRng as _, rngs::SmallRng};

use crate::{
    Error, LogStorage as _, MetadataStorage as _, Result, TopicId, Topition,
    dynostore::{
        CoalesceTuning, CompactRun, DynoStore, RetentionScope, RetentionThresholds,
        tests::{init_tracing, set_config},
    },
};

const CLUSTER: &str = "tansu";
const NODE: i32 = 111;
const PREFIX: &str = "org.env.conn";
const SCHEMA: &str = "org.env.conn.schema";
const ORDERS: &str = "org.env.conn.orders";
const ITEMS: &str = "org.env.conn.items";
const DAY: i64 = 24 * 60 * 60 * 1_000;

fn now_ms() -> i64 {
    DynoStore::now_ms()
}

/// `records` idempotent records stamped `timestamp`.
fn batch_at(records: usize, timestamp: i64, base_sequence: i32) -> Result<deflated::Batch> {
    let mut builder = inflated::Batch::builder()
        .base_timestamp(timestamp)
        .max_timestamp(timestamp)
        .producer_id(7)
        .producer_epoch(0)
        .base_sequence(base_sequence);

    for i in 0..records {
        builder = builder.record(Record::builder().value(Some(Bytes::from(format!("record-{i}")))));
    }

    builder
        .last_offset_delta(records as i32 - 1)
        .build()
        .and_then(deflated::Batch::try_from)
        .map_err(Into::into)
}

fn store(bucket: &InMemory, scope: RetentionScope) -> DynoStore {
    DynoStore::new(CLUSTER, NODE, bucket.clone()).coalesce_tuning(CoalesceTuning {
        retention_scope: Some(scope),
        prefix_compact_min_segments: Some(0),
        maintenance_pass_budget: Some(Duration::ZERO),
        ..Default::default()
    })
}

async fn create_topic(store: &DynoStore, name: &str, configs: &[(&str, &str)]) -> Result<()> {
    _ = store
        .create_topic(
            CreatableTopic::default()
                .name(name.into())
                .num_partitions(1)
                .replication_factor(1)
                .assignments(Some([].into()))
                .configs(Some(
                    configs
                        .iter()
                        .map(|(name, value)| {
                            CreatableTopicConfig::default()
                                .name((*name).into())
                                .value(Some((*value).into()))
                        })
                        .collect(),
                )),
            false,
        )
        .await?;

    Ok(())
}

/// The connector of the issue: a retain-forever schema history, and data topics
/// on the 7-day default. The history was raised to forever after its creation,
/// or it would have a prefix of its own (DEV-1130).
async fn create_connector(store: &DynoStore) -> Result<()> {
    create_topic(store, SCHEMA, &[]).await?;
    set_config(store, SCHEMA, "retention.ms", "-1").await?;
    create_topic(store, ORDERS, &[]).await?;
    create_topic(store, ITEMS, &[]).await
}

/// One slice: topic, base offset, records, age in days.
type Slice = (&'static str, i64, usize, i64);

/// Write segment `seq` out of band, so its records can be as old as the test
/// needs.
async fn put_segment(
    store: &DynoStore,
    bucket: &InMemory,
    seq: u64,
    slices: &[Slice],
) -> Result<()> {
    let substreams = slices
        .iter()
        .map(|&(topic, base, records, age)| {
            batch_at(records, now_ms() - age * DAY, base as i32)
                .map(|batch| (Topition::new(topic, 0), base, vec![batch]))
        })
        .collect::<Result<Vec<_>>>()?;

    let (payload, _) = store.encode_segment_v3(&substreams, 1, seq)?;
    _ = bucket
        .put(
            &Path::from(format!(
                "clusters/{CLUSTER}/prefixes/{PREFIX}/segments/{seq:0>20}.seg"
            )),
            payload,
        )
        .await?;

    Ok(())
}

async fn live_segments(bucket: &InMemory) -> Result<usize> {
    bucket
        .list(Some(&Path::from(format!(
            "clusters/{CLUSTER}/prefixes/{PREFIX}/segments/"
        ))))
        .try_collect::<Vec<_>>()
        .await
        .map(|objects| objects.len())
        .map_err(Into::into)
}

/// Every batch `topic` serves, by offset: its records, timestamp, producer
/// sequence and checksum.
async fn readable(store: &DynoStore, topic: &str) -> Result<BTreeMap<i64, (i32, i64, i32, u32)>> {
    let tp = Topition::new(topic, 0);
    let mut served = BTreeMap::new();
    let mut offset = 0;

    loop {
        let fetched = store
            .fetch(
                &tp,
                offset,
                0,
                1_000_000,
                IsolationLevel::ReadUncommitted,
                Duration::from_millis(50),
            )
            .await;

        let batches = match fetched {
            // A log retention drained whole starts where it ends (#299).
            Err(Error::Api(ErrorCode::OffsetOutOfRange)) => return Ok(served),
            fetched => fetched?,
        };

        let from = offset;
        for batch in batches {
            offset = offset.max(batch.base_offset + batch.last_offset_delta as i64 + 1);
            _ = served.insert(
                batch.base_offset,
                (
                    batch.last_offset_delta + 1,
                    batch.max_timestamp,
                    batch.base_sequence,
                    batch.crc,
                ),
            );
        }

        if offset == from {
            return Ok(served);
        }
    }
}

async fn thresholds(store: &DynoStore) -> Result<RetentionThresholds> {
    store
        .segment_retention_thresholds(now_ms(), None)
        .await
        .map(|mut thresholds| thresholds.remove(PREFIX).expect("a threshold"))
}

/// Expire the prefix as a maintenance tick does.
async fn expire(store: &DynoStore) -> Result<u64> {
    let thresholds = thresholds(store).await?;
    store
        .expire_prefix_segments_if_due(PREFIX, thresholds)
        .await
}

/// Ten 30-day-old segments of data, the lowest also holding a schema slice, and
/// a fresh one.
async fn put_connector_log(store: &DynoStore, bucket: &InMemory) -> Result<()> {
    for seq in 0..10 {
        let base = seq as i64 * 10;
        let mut slices = vec![(ORDERS, base, 10, 30), (ITEMS, base, 10, 30)];
        if seq == 0 {
            slices.push((SCHEMA, 0, 5, 30));
        }
        put_segment(store, bucket, seq, &slices).await?;
    }

    put_segment(
        store,
        bucket,
        10,
        &[(ORDERS, 100, 10, 0), (ITEMS, 100, 10, 0)],
    )
    .await
}

/// The regression: one mixed segment low in the log held every segment above
/// it. The data expires, the schema history stays whole from offset 0, and its
/// batches are the ones that were written. A second pass has nothing to do, and
/// neither has a store that reads the bucket cold.
#[tokio::test]
async fn one_retain_forever_slice_does_not_hold_the_prefix() -> Result<()> {
    let _guard = init_tracing()?;

    let bucket = InMemory::new();
    let store = store(&bucket, RetentionScope::Topic);
    create_connector(&store).await?;
    put_connector_log(&store, &bucket).await?;

    let schema = readable(&store, SCHEMA).await?;
    assert_eq!(1, schema.len());

    assert_eq!(10, expire(&store).await?);

    // The fresh segment and the carved one.
    assert_eq!(2, live_segments(&bucket).await?);
    assert_eq!(0, expire(&store).await?);
    assert_eq!(2, live_segments(&bucket).await?);

    let cold = self::store(&bucket, RetentionScope::Topic);
    for store in [&store, &cold] {
        assert_eq!(schema, readable(store, SCHEMA).await?);
        for topic in [ORDERS, ITEMS] {
            assert_eq!(
                vec![100],
                readable(store, topic)
                    .await?
                    .into_keys()
                    .collect::<Vec<_>>()
            );
        }
    }

    Ok(())
}

/// The same through the maintenance pass itself.
#[tokio::test]
async fn a_maintenance_pass_carves_and_expires() -> Result<()> {
    let _guard = init_tracing()?;

    let bucket = InMemory::new();
    let store = store(&bucket, RetentionScope::Topic);
    create_connector(&store).await?;
    put_connector_log(&store, &bucket).await?;
    let schema = readable(&store, SCHEMA).await?;

    let (deleted, _) = store.maintain_prefix_segments(now_ms(), None).await?;
    assert_eq!(10, deleted);
    assert_eq!(schema, readable(&store, SCHEMA).await?);

    Ok(())
}

/// Until it is asked for, retention deletes what it always did, and reports
/// what it would delete.
#[tokio::test]
async fn the_default_only_reports() -> Result<()> {
    let _guard = init_tracing()?;

    let bucket = InMemory::new();
    let store = DynoStore::new(CLUSTER, NODE, bucket.clone());
    create_connector(&store).await?;
    put_connector_log(&store, &bucket).await?;

    assert_eq!(0, expire(&store).await?);
    assert_eq!(11, live_segments(&bucket).await?);

    let plan = store
        .report_expiry_dry_run(PREFIX, &thresholds(&store).await?)
        .await?;
    assert_eq!((0..10).collect::<BTreeSet<u64>>(), plan.expirable);
    assert_eq!(vec![&0], plan.carve.keys().collect::<Vec<_>>());
    assert!(plan.bytes > 0);
    assert_eq!(11, live_segments(&bucket).await?);

    Ok(())
}

/// A schema slice younger than the data's retention is not carved yet: the
/// segment waits until all of it is that old, as one of data alone would.
#[tokio::test]
async fn a_recent_long_retention_slice_is_not_carved() -> Result<()> {
    let _guard = init_tracing()?;

    let bucket = InMemory::new();
    let store = store(&bucket, RetentionScope::Topic);
    create_connector(&store).await?;
    put_segment(
        &store,
        &bucket,
        0,
        &[(ORDERS, 0, 10, 30), (SCHEMA, 0, 5, 1)],
    )
    .await?;

    assert_eq!(0, expire(&store).await?);
    assert_eq!(1, live_segments(&bucket).await?);

    Ok(())
}

/// Carving does not loosen #471: a schema history is no reason to delete data
/// out of the middle of its log.
#[tokio::test]
async fn data_is_still_only_trimmed_from_the_head() -> Result<()> {
    let _guard = init_tracing()?;

    let bucket = InMemory::new();
    let store = store(&bucket, RetentionScope::Topic);
    create_connector(&store).await?;
    put_segment(&store, &bucket, 0, &[(ORDERS, 0, 10, 0)]).await?;
    put_segment(
        &store,
        &bucket,
        1,
        &[(ORDERS, 10, 10, 30), (SCHEMA, 0, 5, 30)],
    )
    .await?;
    put_segment(&store, &bucket, 2, &[(ORDERS, 20, 10, 0)]).await?;

    let before = readable(&store, ORDERS).await?;
    assert_eq!(0, expire(&store).await?);
    assert_eq!(before, readable(&store, ORDERS).await?);
    assert_eq!(3, live_segments(&bucket).await?);

    Ok(())
}

/// A pass that stops between the carve and the delete leaves both copies. The
/// next one deletes the original without carving it again.
#[tokio::test]
async fn an_interrupted_carve_is_finished_by_the_next_pass() -> Result<()> {
    let _guard = init_tracing()?;

    let bucket = InMemory::new();
    let first = store(&bucket, RetentionScope::Topic);
    create_connector(&first).await?;
    put_connector_log(&first, &bucket).await?;
    let schema = readable(&first, SCHEMA).await?;

    let applied = thresholds(&first).await?;
    assert_eq!(
        1,
        first.carve_outlived_slices(PREFIX, &applied).await?.len()
    );
    // The originals, the carved segment and its claim.
    assert_eq!(13, live_segments(&bucket).await?);
    assert_eq!(schema, readable(&first, SCHEMA).await?);

    first.refresh_prefix_index_forced(PREFIX).await?;
    let plan = first.plan_expiry(PREFIX, &applied, true)?;
    assert!(plan.carve.is_empty());
    assert_eq!((0..10).collect::<BTreeSet<u64>>(), plan.expirable);

    assert_eq!(10, expire(&first).await?);
    assert_eq!(schema, readable(&first, SCHEMA).await?);

    Ok(())
}

/// A deleted topic's slices have no retention left to read, so they keep the
/// prefix's longest: carved here, not deleted, and holding nothing back.
#[tokio::test]
async fn a_deleted_topics_slices_are_kept_without_blocking() -> Result<()> {
    let _guard = init_tracing()?;

    let bucket = InMemory::new();
    let store = store(&bucket, RetentionScope::Topic);
    create_connector(&store).await?;
    put_segment(
        &store,
        &bucket,
        0,
        &[(ORDERS, 0, 10, 30), (ITEMS, 0, 10, 30)],
    )
    .await?;
    put_segment(&store, &bucket, 1, &[(ORDERS, 10, 10, 30)]).await?;
    _ = store.delete_topic(&TopicId::Name(ITEMS.into())).await?;

    // The replica that deletes a topic knows its truncation floor; a maintainer
    // usually does not.
    let maintainer = self::store(&bucket, RetentionScope::Topic);
    assert_eq!(2, expire(&maintainer).await?);

    let index = maintainer.prefixes.index()?;
    let topics: Vec<String> = index[PREFIX]
        .segments
        .values()
        .flat_map(|cached| &cached.footer.entries)
        .map(|entry| entry.topic.to_string())
        .collect();
    assert_eq!(vec![ITEMS.to_owned()], topics);

    Ok(())
}

/// A slice sharing offsets with another segment (#461) is not carved: a copy at
/// a new sequence could change which of the two serves them.
#[tokio::test]
async fn a_clipped_slice_is_not_carved() -> Result<()> {
    let _guard = init_tracing()?;

    let bucket = InMemory::new();
    let store = store(&bucket, RetentionScope::Topic);
    create_connector(&store).await?;
    put_segment(&store, &bucket, 0, &[(SCHEMA, 0, 5, 30)]).await?;
    put_segment(
        &store,
        &bucket,
        1,
        &[(ORDERS, 0, 10, 30), (SCHEMA, 3, 5, 30)],
    )
    .await?;

    let before = readable(&store, SCHEMA).await?;
    assert_eq!(0, expire(&store).await?);
    assert_eq!(2, live_segments(&bucket).await?);
    assert_eq!(before, readable(&store, SCHEMA).await?);

    Ok(())
}

/// Compaction keeps carved segments among themselves. Merged with
/// short-retention ones they would hold the prefix again.
#[tokio::test]
async fn compaction_keeps_carved_segments_apart() -> Result<()> {
    let _guard = init_tracing()?;

    let bucket = InMemory::new();
    let store = DynoStore::new(CLUSTER, NODE, bucket.clone()).coalesce_tuning(CoalesceTuning {
        retention_scope: Some(RetentionScope::Topic),
        prefix_compact_min_segments: Some(1),
        prefix_compact_keep_hot: Some(0),
        ..Default::default()
    });
    create_connector(&store).await?;

    // Schema history already carved, interleaved with live data.
    for seq in 0..8 {
        let base = seq as i64 / 2 * 5;
        let slice = if seq % 2 == 0 {
            (SCHEMA, base, 5, 30)
        } else {
            (ORDERS, base, 5, 1)
        };
        put_segment(&store, &bucket, seq, &[slice]).await?;
    }

    let before = (
        readable(&store, SCHEMA).await?,
        readable(&store, ORDERS).await?,
    );
    _ = thresholds(&store).await?;
    store.refresh_prefix_index_forced(PREFIX).await?;
    while let CompactRun::Merged(_) = store.compact_prefix_segments(PREFIX).await? {}

    {
        let index = store.prefixes.index()?;
        let merged: Vec<BTreeSet<String>> = index[PREFIX]
            .segments
            .values()
            .filter(|cached| !cached.footer.entries.is_empty())
            .map(|cached| {
                cached
                    .footer
                    .entries
                    .iter()
                    .map(|entry| entry.topic.to_string())
                    .collect()
            })
            .collect();
        assert_eq!(2, merged.len(), "{merged:?}");
        assert!(merged.iter().all(|topics| topics.len() == 1), "{merged:?}");
    }

    assert_eq!(
        before,
        (
            readable(&store, SCHEMA).await?,
            readable(&store, ORDERS).await?
        )
    );

    Ok(())
}

/// Over random logs — three retentions, record ages that need not follow
/// offsets, any mix of slices per segment — with compaction between passes:
/// every batch within its own topic's retention reads back unchanged, and what
/// goes only ever goes from the head.
#[tokio::test]
async fn every_offset_within_its_own_retention_stays_readable() -> Result<()> {
    let _guard = init_tracing()?;

    const TOPICS: [(&str, i64); 3] = [(SCHEMA, i64::MAX), (ITEMS, 20), (ORDERS, 7)];

    let mut expired = 0;

    for seed in 0..60 {
        let mut rng = SmallRng::seed_from_u64(seed);
        let bucket = InMemory::new();
        let store = DynoStore::new(CLUSTER, NODE, bucket.clone()).coalesce_tuning(CoalesceTuning {
            retention_scope: Some(RetentionScope::Topic),
            prefix_compact_min_segments: Some(2),
            prefix_compact_keep_hot: Some(1),
            ..Default::default()
        });
        create_topic(&store, SCHEMA, &[]).await?;
        set_config(&store, SCHEMA, "retention.ms", "-1").await?;
        create_topic(&store, ITEMS, &[("retention.ms", &(20 * DAY).to_string())]).await?;
        create_topic(&store, ORDERS, &[]).await?;

        let segments = rng.random_range(4..16);
        let mut next = [0i64; 3];
        for seq in 0..segments {
            let age = (segments - seq) as i64 * 4;
            let mut slices: Vec<Slice> = Vec::new();
            for (at, (topic, _)) in TOPICS.iter().enumerate() {
                if rng.random_bool(0.6) {
                    let records = rng.random_range(1..5);
                    let jitter = if rng.random_bool(0.1) { 25 } else { 0 };
                    slices.push((*topic, next[at], records, (age - jitter).max(0)));
                    next[at] += records as i64;
                }
            }
            if !slices.is_empty() {
                put_segment(&store, &bucket, seq, &slices).await?;
            }
        }

        store.refresh_prefix_index_forced(PREFIX).await?;
        let mut before = BTreeMap::new();
        for (topic, _) in TOPICS {
            _ = before.insert(topic, readable(&store, topic).await?);
        }

        for pass in 0..3 {
            expired += expire(&store).await?;

            for (topic, days) in TOPICS {
                let after = readable(&store, topic).await?;
                let head = after.keys().next().copied().unwrap_or(i64::MAX);

                let survivors: BTreeMap<_, _> = before[topic]
                    .iter()
                    .filter(|(offset, _)| **offset >= head)
                    .map(|(offset, batch)| (*offset, *batch))
                    .collect();
                assert_eq!(survivors, after, "seed {seed} pass {pass} {topic}: a hole");

                let cutoff = now_ms().saturating_sub(days.saturating_mul(DAY));
                assert!(
                    before[topic]
                        .iter()
                        .filter(|(offset, _)| **offset < head)
                        .all(|(_, (_, timestamp, ..))| *timestamp < cutoff),
                    "seed {seed} pass {pass} {topic}: expired early"
                );
            }

            _ = store.compact_prefix_segments(PREFIX).await?;
        }
    }

    assert!(expired > 60, "only {expired} segments expired");

    Ok(())
}
