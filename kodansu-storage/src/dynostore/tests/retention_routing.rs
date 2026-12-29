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

//! A topic created to be retained forever gets a prefix of its own (DEV-1130).
//!
//! Sharing its connector's prefix, it either holds the data beside it or has to
//! be carved out (DEV-1128). These tests pin that a new one is kept apart, that
//! an existing one stays where its records are, and that maintenance follows
//! where a topic was pinned rather than what its configs say now.

use std::{collections::BTreeSet, time::Duration};

use bytes::Bytes;
use futures::TryStreamExt as _;
use kodansu_sans_io::{
    IsolationLevel,
    create_topics_request::{CreatableTopic, CreatableTopicConfig},
};
use object_store::{ObjectStore as _, ObjectStoreExt as _, memory::InMemory, path::Path};

use crate::{
    LogStorage as _, MetadataStorage as _, Result, TopicDefaults, Topition,
    dynostore::{
        DynoStore, TopicRouting,
        tests::{batch_stamped, init_tracing, set_config},
    },
};

const CLUSTER: &str = "tansu";
const NODE: i32 = 111;
const PREFIX: &str = "org.env.conn";
const SCHEMA: &str = "org.env.conn.schema";
const ORDERS: &str = "org.env.conn.orders";
const DAY: i64 = 24 * 60 * 60 * 1_000;

/// `Long.MAX_VALUE`, which is how Debezium asks for an infinite retention.
const LONG_MAX: &str = "9223372036854775807";

fn store(bucket: &InMemory) -> DynoStore {
    DynoStore::new(CLUSTER, NODE, bucket.clone())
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

/// One record, 30 days old: past the 7-day default.
async fn produce_old(store: &DynoStore, topic: &str) -> Result<i64> {
    store
        .produce(
            None,
            &Topition::new(topic, 0),
            batch_stamped(&[DynoStore::now_ms() - 30 * DAY])?,
        )
        .await
}

async fn segments(bucket: &InMemory, prefix: &str) -> Result<usize> {
    bucket
        .list(Some(&Path::from(format!(
            "clusters/{CLUSTER}/prefixes/{prefix}/segments/"
        ))))
        .try_collect::<Vec<_>>()
        .await
        .map(|objects| objects.len())
        .map_err(Into::into)
}

async fn records(store: &DynoStore, topic: &str) -> Result<usize> {
    store
        .fetch(
            &Topition::new(topic, 0),
            0,
            0,
            1_000_000,
            IsolationLevel::ReadUncommitted,
            Duration::from_millis(50),
        )
        .await
        .map(|batches| {
            batches
                .iter()
                .map(|batch| batch.last_offset_delta as usize + 1)
                .sum()
        })
}

async fn pinned(store: &DynoStore, topic: &str) -> Result<String> {
    store.routed_prefix_of(&Topition::new(topic, 0)).await
}

/// The longest retention maintenance holds each prefix to.
async fn longest(store: &DynoStore, prefix: &str) -> Result<Option<i64>> {
    store
        .segment_retention_thresholds(0, None)
        .await
        .map(|thresholds| thresholds.get(prefix).map(|found| -found.longest))
}

/// Make `topic` one created before DEV-1130: pinned to its connector's prefix,
/// with no prefix in its metadata.
async fn predate(store: &DynoStore, bucket: &InMemory, topic: &str) -> Result<()> {
    store
        .topic_meta(topic)?
        .with_mut(&store.object_store, |metadata| {
            metadata.routing_prefix = None;
            Ok(())
        })
        .await?;

    let pin = serde_json::to_vec(&TopicRouting {
        prefix: PREFIX.into(),
        substream_id: None,
    })?;
    _ = bucket
        .put(&store.topic_routing_path(topic), Bytes::from(pin).into())
        .await?;

    Ok(())
}

/// Either spelling of forever gives the topic its own prefix, and its
/// connector's then expires under the default `retention_scope`.
#[tokio::test]
async fn a_retain_forever_topic_does_not_hold_its_connector() -> Result<()> {
    let _guard = init_tracing()?;

    for forever in ["-1", LONG_MAX] {
        let bucket = InMemory::new();
        let store = store(&bucket);
        create_topic(&store, SCHEMA, &[("retention.ms", forever)]).await?;
        create_topic(&store, ORDERS, &[]).await?;

        assert_eq!(SCHEMA, pinned(&store, SCHEMA).await?);
        assert_eq!(PREFIX, pinned(&store, ORDERS).await?);

        _ = produce_old(&store, SCHEMA).await?;
        _ = produce_old(&store, ORDERS).await?;

        let maintainer = self::store(&bucket);
        let (deleted, _) = maintainer
            .maintain_prefix_segments(DynoStore::now_ms(), None)
            .await?;

        assert_eq!(1, deleted, "retention.ms={forever}");
        assert_eq!(0, segments(&bucket, PREFIX).await?);
        assert_eq!(1, segments(&bucket, SCHEMA).await?);
        assert_eq!(1, records(&self::store(&bucket), SCHEMA).await?);
    }

    Ok(())
}

/// A finite retention, however long, still shares its connector's prefix.
#[tokio::test]
async fn a_finite_retention_is_not_kept_apart() -> Result<()> {
    let _guard = init_tracing()?;

    let store = store(&InMemory::new());
    create_topic(
        &store,
        SCHEMA,
        &[("retention.ms", &(3_650 * DAY).to_string())],
    )
    .await?;

    assert_eq!(PREFIX, pinned(&store, SCHEMA).await?);

    Ok(())
}

/// A broker that retains everything forever has no mix to avoid, so its default
/// does not cost a prefix per topic. A `compact` default still does: compacted
/// topics cannot share (#175).
#[tokio::test]
async fn only_a_policy_default_separates_topics() -> Result<()> {
    let _guard = init_tracing()?;

    let forever = store(&InMemory::new()).topic_defaults(TopicDefaults {
        retention_ms: -1,
        ..Default::default()
    });
    create_topic(&forever, ORDERS, &[]).await?;
    assert_eq!(PREFIX, pinned(&forever, ORDERS).await?);

    let compacted = store(&InMemory::new()).topic_defaults(TopicDefaults {
        cleanup_policy: Some("compact".into()),
        ..Default::default()
    });
    create_topic(&compacted, ORDERS, &[]).await?;
    assert_eq!(ORDERS, pinned(&compacted, ORDERS).await?);

    Ok(())
}

/// A topic that was already sharing keeps sharing: its records stay readable,
/// new ones join them, and its retention still counts for that prefix.
#[tokio::test]
async fn an_existing_topic_stays_where_its_records_are() -> Result<()> {
    let _guard = init_tracing()?;

    let bucket = InMemory::new();
    let seed = store(&bucket);
    create_topic(&seed, SCHEMA, &[("retention.ms", LONG_MAX)]).await?;
    predate(&seed, &bucket, SCHEMA).await?;

    let writer = store(&bucket);
    assert_eq!(PREFIX, pinned(&writer, SCHEMA).await?);
    assert_eq!(0, produce_old(&writer, SCHEMA).await?);

    let upgraded = store(&bucket);
    assert_eq!(1, produce_old(&upgraded, SCHEMA).await?);
    assert_eq!(2, records(&store(&bucket), SCHEMA).await?);
    assert_eq!(2, segments(&bucket, PREFIX).await?);
    assert_eq!(0, segments(&bucket, SCHEMA).await?);

    assert_eq!(Some(i64::MAX), longest(&upgraded, PREFIX).await?);
    assert_eq!(None, longest(&upgraded, SCHEMA).await?);

    Ok(())
}

/// Changing `retention.ms`, either way, moves neither the records nor the prefix
/// the retention applies to.
#[tokio::test]
async fn altering_retention_moves_nothing() -> Result<()> {
    let _guard = init_tracing()?;

    let bucket = InMemory::new();
    let store = store(&bucket);
    create_topic(&store, SCHEMA, &[("retention.ms", "-1")]).await?;
    create_topic(&store, ORDERS, &[]).await?;
    _ = produce_old(&store, SCHEMA).await?;

    set_config(&store, SCHEMA, "retention.ms", &DAY.to_string()).await?;
    set_config(&store, ORDERS, "retention.ms", "-1").await?;

    let cold = self::store(&bucket);
    assert_eq!(SCHEMA, pinned(&cold, SCHEMA).await?);
    assert_eq!(PREFIX, pinned(&cold, ORDERS).await?);
    assert_eq!(Some(DAY), longest(&cold, SCHEMA).await?);
    assert_eq!(Some(i64::MAX), longest(&cold, PREFIX).await?);
    assert_eq!(None, longest(&cold, ORDERS).await?);

    let (deleted, _) = cold
        .maintain_prefix_segments(DynoStore::now_ms(), None)
        .await?;
    assert_eq!(1, deleted);
    assert_eq!(0, segments(&bucket, SCHEMA).await?);

    Ok(())
}

/// The same holds for `cleanup.policy`, and the per-key pass never runs over a
/// shared prefix: it would drop the siblings' records.
#[tokio::test]
async fn altering_the_policy_moves_nothing() -> Result<()> {
    let _guard = init_tracing()?;

    let store = store(&InMemory::new());
    create_topic(&store, SCHEMA, &[("cleanup.policy", "compact")]).await?;
    create_topic(&store, ORDERS, &[]).await?;
    assert_eq!(
        BTreeSet::from([SCHEMA.to_owned()]),
        store.per_key_compact_prefixes(None).await?
    );

    set_config(&store, SCHEMA, "cleanup.policy", "delete").await?;
    set_config(&store, SCHEMA, "retention.ms", &DAY.to_string()).await?;
    set_config(&store, ORDERS, "cleanup.policy", "compact,delete").await?;

    assert_eq!(Some(DAY), longest(&store, SCHEMA).await?);
    assert_eq!(Some(7 * DAY), longest(&store, PREFIX).await?);
    assert!(store.per_key_compact_prefixes(None).await?.is_empty());

    Ok(())
}

/// Maintenance finds every prefix without reading a pin: with the pins gone it
/// answers the same, and it does not write them back as resolving one would.
#[tokio::test]
async fn maintenance_reads_no_pin() -> Result<()> {
    let _guard = init_tracing()?;

    let bucket = InMemory::new();
    let store = store(&bucket);
    create_topic(&store, SCHEMA, &[("retention.ms", "-1")]).await?;
    create_topic(&store, ORDERS, &[]).await?;
    for topic in [SCHEMA, ORDERS] {
        bucket.delete(&store.topic_routing_path(topic)).await?;
    }

    let cold = self::store(&bucket);
    let expected = BTreeSet::from([PREFIX.to_owned(), SCHEMA.to_owned()]);
    assert_eq!(expected, cold.claim_maintenance_prefixes(0).await?);
    assert_eq!(
        expected,
        cold.compactable_prefixes(None).await?.into_iter().collect()
    );
    assert_eq!(Some(i64::MAX), longest(&cold, SCHEMA).await?);
    assert_eq!(Some(7 * DAY), longest(&cold, PREFIX).await?);

    for topic in [SCHEMA, ORDERS] {
        assert_eq!(None, cold.read_routing_pin(topic).await?);
    }

    Ok(())
}

/// A peer that resolves the topic before its pin is written, or after its
/// creator died there, pins the prefix the creator chose.
#[tokio::test]
async fn a_missing_pin_is_restored_from_the_metadata() -> Result<()> {
    let _guard = init_tracing()?;

    let bucket = InMemory::new();
    let store = store(&bucket);
    create_topic(&store, SCHEMA, &[("retention.ms", "-1")]).await?;
    bucket.delete(&store.topic_routing_path(SCHEMA)).await?;

    let peer = self::store(&bucket);
    assert_eq!(SCHEMA, pinned(&peer, SCHEMA).await?);
    assert_eq!(
        Some(SCHEMA.to_owned()),
        peer.read_routing_pin(SCHEMA)
            .await?
            .map(|routing| routing.prefix)
    );

    Ok(())
}
