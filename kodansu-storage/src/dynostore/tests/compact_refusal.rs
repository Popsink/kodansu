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

//! A compaction refusal says what kind of break refused it (#594).
//!
//! Every break in a run's tiling refuses the run, and every one used to be the
//! same `ERROR` line — ~58k a week on the EU fleet, while the read-path checks
//! on both fleets found every conclusive sample readable. These pin the class
//! [`DynoStore::classify_tiling_break`] gives each shape against a real store,
//! so the one class that means a lost record, `missing`, is the only `ERROR`.

use std::{
    collections::{BTreeMap, BTreeSet},
    time::{Duration, SystemTime},
};

use object_store::{ObjectStoreExt as _, memory::InMemory, path::Path};

use crate::MetadataStorage as _;
use kodansu_sans_io::{
    create_topics_request::{CreatableTopic, CreatableTopicConfig},
    record::{Record, deflated, inflated},
};

use crate::{
    Result, Topition,
    dynostore::{
        CoalesceTuning, CompactRun, DynoStore, Substream,
        compaction::TilingBreak,
        tests::{batch_stamped, init_tracing},
    },
};

use bytes::Bytes;

const CLUSTER: &str = "tansu";
const NODE: i32 = 111;
const PREFIX: &str = "org.env.conn";
const TOPIC: &str = "org.env.conn.tab";

/// The run every test classifies: the two segments either side of the gap.
const RUN: [u64; 2] = [0, 1];

/// The gap between them: `[50, 100)` is in neither.
const GAP: (i64, i64) = (50, 100);

/// A non-idempotent batch occupying `records` offsets.
fn batch(records: usize) -> Result<deflated::Batch> {
    let mut builder = inflated::Batch::builder();

    for i in 0..records {
        builder = builder.record(Record::builder().value(Some(Bytes::copy_from_slice(
            format!("record-{i}").as_bytes(),
        ))));
    }

    builder
        .last_offset_delta(records as i32 - 1)
        .build()
        .and_then(deflated::Batch::try_from)
        .map_err(Into::into)
}

/// Every eligible segment but the newest, which stays hot: so a segment
/// written last sits outside any run the older ones form.
fn new_store(bucket: &InMemory) -> DynoStore {
    DynoStore::new(CLUSTER, NODE, bucket.clone()).coalesce_tuning(CoalesceTuning {
        prefix_compact_min_segments: Some(1),
        prefix_compact_keep_hot: Some(1),
        prefix_compact_target_bytes: Some(1 << 20),
        ..Default::default()
    })
}

async fn create_topic(store: &DynoStore, configs: &[(&str, &str)]) -> Result<()> {
    _ = store
        .create_topic(
            CreatableTopic::default()
                .name(TOPIC.into())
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

/// Write segment `seq` out of band: one region for `TOPIC` partition 0 at
/// `base` — the only way to lay out a gap, since no healthy write path does.
async fn put_segment(
    store: &DynoStore,
    bucket: &InMemory,
    seq: u64,
    base: i64,
    batch: deflated::Batch,
) -> Result<()> {
    put_segment_in(store, bucket, PREFIX, seq, base, batch).await
}

/// [`put_segment`] under `prefix`: a compacted topic's is its own name.
async fn put_segment_in(
    store: &DynoStore,
    bucket: &InMemory,
    prefix: &str,
    seq: u64,
    base: i64,
    batch: deflated::Batch,
) -> Result<()> {
    let (payload, _footer) =
        store.encode_segment_v3(&[(Topition::new(TOPIC, 0), base, vec![batch])], 1, seq)?;
    let path = Path::from(format!(
        "clusters/{CLUSTER}/prefixes/{prefix}/segments/{seq:0>20}.seg"
    ));
    _ = bucket.put(&path, payload).await?;

    Ok(())
}

/// A batch with one record per key, at consecutive offset deltas.
fn keyed(keys: &[&str]) -> Result<deflated::Batch> {
    keys.iter()
        .enumerate()
        .fold(inflated::Batch::builder(), |builder, (n, key)| {
            builder.record(
                Record::builder()
                    .offset_delta(n as i32)
                    .key(Some(Bytes::copy_from_slice(key.as_bytes())))
                    .value(Some(Bytes::copy_from_slice(
                        format!("value-{n}").as_bytes(),
                    ))),
            )
        })
        .last_offset_delta(keys.len() as i32 - 1)
        .build()
        .and_then(deflated::Batch::try_from)
        .map_err(Into::into)
}

/// The `(seq, from, to)` spans the fenced view of `TOPIC` serves in `prefix`.
fn served(store: &DynoStore, prefix: &str) -> Result<Vec<(u64, i64, i64)>> {
    Ok(store
        .valid_substream_segments(prefix, &Substream::Name(TOPIC.into()), 0)?
        .into_iter()
        .map(|fenced| (fenced.seq, fenced.served_from, fenced.end()))
        .collect())
}

/// Just the `[from, to)` of each span [`served`] returns.
fn offsets(spans: &[(u64, i64, i64)]) -> Vec<(i64, i64)> {
    spans.iter().map(|(_, from, to)| (*from, *to)).collect()
}

/// `[0, 50)` in segment 0 and `[100, 150)` in segment 1: [`GAP`] between them.
async fn put_gap(store: &DynoStore, bucket: &InMemory) -> Result<()> {
    put_segment(store, bucket, 0, 0, batch(50)?).await?;
    put_segment(store, bucket, 1, 100, batch(50)?).await
}

async fn classify(store: &DynoStore) -> Result<TilingBreak> {
    store.refresh_prefix_index_forced(PREFIX).await?;

    Ok(store
        .classify_tiling_break(
            PREFIX,
            &Substream::Name(TOPIC.into()),
            &Topition::new(TOPIC, 0),
            &RUN,
            GAP,
        )
        .await)
}

/// The fleet's common case: a merged segment at a fresh *high* sequence holds
/// the low offsets between two older run members. Nothing is lost — the run is
/// still refused, but at `debug`.
///
/// This is the test that fails if every break were classed `missing`.
#[tokio::test]
async fn a_gap_served_outside_the_run_is_outside_run() -> Result<()> {
    let _guard = init_tracing()?;

    let bucket = InMemory::new();
    let store = new_store(&bucket);
    create_topic(&store, &[]).await?;

    put_gap(&store, &bucket).await?;
    put_segment(&store, &bucket, 2, 50, batch(50)?).await?;

    assert_eq!(TilingBreak::OutsideRun, classify(&store).await?);
    assert_eq!(tracing::Level::DEBUG, TilingBreak::OutsideRun.level());

    Ok(())
}

/// Offsets a `DeleteRecords` floor already hides are not a loss.
#[tokio::test]
async fn a_gap_under_the_truncation_floor_is_below_log_start() -> Result<()> {
    let _guard = init_tracing()?;

    let bucket = InMemory::new();
    let store = new_store(&bucket);
    create_topic(&store, &[]).await?;

    put_gap(&store, &bucket).await?;
    store.refresh_prefix_index_forced(PREFIX).await?;
    _ = store
        .delete_records_before(&Topition::new(TOPIC, 0), 120)
        .await?;

    assert_eq!(TilingBreak::BelowLogStart, classify(&store).await?);
    assert_eq!(tracing::Level::DEBUG, TilingBreak::BelowLogStart.level());

    Ok(())
}

/// The EU shape from #594: the segment below the gap is past retention, so the
/// log will start at the segment above it once retention runs.
#[tokio::test]
async fn a_gap_above_an_aged_head_is_below_log_start() -> Result<()> {
    let _guard = init_tracing()?;

    let bucket = InMemory::new();
    let store = new_store(&bucket);
    create_topic(&store, &[("retention.ms", "3600000")]).await?;

    let now = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .map(|since| since.as_millis() as i64)
        .unwrap_or_default();
    let aged = now - Duration::from_secs(2 * 3_600).as_millis() as i64;

    put_segment(&store, &bucket, 0, 0, batch_stamped(&[aged; 50])?).await?;
    put_segment(&store, &bucket, 1, 100, batch_stamped(&[now; 50])?).await?;

    assert_eq!(TilingBreak::BelowLogStart, classify(&store).await?);

    Ok(())
}

/// A key-compacted topic's gaps are expected, not lost.
#[tokio::test]
async fn a_gap_on_a_compacted_topic_is_compacted_topic() -> Result<()> {
    let _guard = init_tracing()?;

    let bucket = InMemory::new();
    let store = new_store(&bucket);
    create_topic(&store, &[("cleanup.policy", "compact")]).await?;

    put_gap(&store, &bucket).await?;

    assert_eq!(TilingBreak::CompactedTopic, classify(&store).await?);
    assert_eq!(tracing::Level::DEBUG, TilingBreak::CompactedTopic.level());

    Ok(())
}

/// #461: offsets above the log start that no live segment holds, on a
/// delete-policy topic. The one class that stays an `ERROR`.
#[tokio::test]
async fn a_gap_nothing_serves_is_missing() -> Result<()> {
    let _guard = init_tracing()?;

    let bucket = InMemory::new();
    let store = new_store(&bucket);
    create_topic(&store, &[]).await?;

    put_gap(&store, &bucket).await?;

    assert_eq!(TilingBreak::Missing, classify(&store).await?);
    assert_eq!(tracing::Level::ERROR, TilingBreak::Missing.level());

    Ok(())
}

/// Selection does not build a run across a segment outside it (#594): the
/// fleet's `outside_run` shape, where segment 3 holds `[50, 100)` at a higher
/// sequence than the segments either side of it, and stays hot.
///
/// Until #594 selection built `[0, 1, 2]`, fetched it, refused it at the
/// tiling check and learned a seam — once for every merged segment. Now it
/// never builds it: `[0]` is left alone, and `[1, 2]`, which tile, merge.
#[tokio::test]
async fn selection_stops_a_run_before_a_segment_outside_it() -> Result<()> {
    let _guard = init_tracing()?;

    let bucket = InMemory::new();
    let store = new_store(&bucket);
    create_topic(&store, &[]).await?;

    put_gap(&store, &bucket).await?;
    put_segment(&store, &bucket, 2, 150, batch(50)?).await?;
    put_segment(&store, &bucket, 3, 50, batch(50)?).await?;

    assert!(matches!(
        store.compact_prefix_segments(PREFIX).await?,
        CompactRun::Merged(2),
    ));
    assert!(store.compact_seams_of(PREFIX)?.is_empty());

    let served = served(&store, PREFIX)?;
    assert_eq!(vec![(0, 50), (50, 100), (100, 200)], offsets(&served));
    assert_eq!((0, 3), (served[0].0, served[1].0));

    Ok(())
}

/// A hole nothing serves is still met, refused and learned (#461): selection
/// only steers around a gap other segments fill, or one it already knows, so
/// `missing` keeps its `ERROR`. What it learns is the offsets (DEV-1129).
#[tokio::test]
async fn selection_still_meets_a_hole_nothing_serves() -> Result<()> {
    let _guard = init_tracing()?;

    let bucket = InMemory::new();
    let store = new_store(&bucket);
    create_topic(&store, &[]).await?;

    put_gap(&store, &bucket).await?;
    put_segment(&store, &bucket, 2, 150, batch(50)?).await?;

    assert!(matches!(
        store.compact_prefix_segments(PREFIX).await?,
        CompactRun::Retry,
    ));
    assert!(store.compact_seams_of(PREFIX)?.is_empty());
    assert_eq!(
        BTreeMap::from([((Substream::Name(TOPIC.into()), 0), vec![GAP])]),
        store.compact_holes_of(PREFIX)?,
    );

    Ok(())
}

/// The run [`DynoStore::select_compaction_run`] picks over every eligible
/// segment, `keep_hot` aside.
fn selected(store: &DynoStore) -> Result<Vec<u64>> {
    let segs: Vec<(u64, i64, i64, usize)> = {
        let index = store.prefixes.index()?;
        index
            .get(PREFIX)
            .map(|entry| {
                entry
                    .segments
                    .iter()
                    .map(|(seq, cached)| {
                        let bytes = cached.footer.entries.iter().map(|e| e.byte_len as usize);
                        (*seq, 0, 0, bytes.sum())
                    })
                    .collect()
            })
            .unwrap_or_default()
    };

    let eligible = &segs[..segs.len() - 1];
    let none = BTreeSet::new();
    Ok(store
        .select_compaction_run(
            PREFIX,
            eligible,
            &none,
            &none,
            &store.compact_holes_of(PREFIX)?,
        )?
        .0)
}

/// A merged segment lands among younger segments holding the low offsets of
/// the ones it replaced (DEV-692): selection steps over it and merges `[0, 2]`
/// around it, where it used to stop at it and leave a run of one.
#[tokio::test]
async fn selection_steps_over_a_merged_segment_among_younger_ones() -> Result<()> {
    let _guard = init_tracing()?;

    let bucket = InMemory::new();
    let store = new_store(&bucket);
    create_topic(&store, &[]).await?;

    put_segment(&store, &bucket, 0, 100, batch(50)?).await?;
    put_segment(&store, &bucket, 1, 0, batch(50)?).await?;
    put_segment(&store, &bucket, 2, 150, batch(50)?).await?;
    put_segment(&store, &bucket, 3, 50, batch(50)?).await?;

    assert!(matches!(
        store.compact_prefix_segments(PREFIX).await?,
        CompactRun::Merged(2),
    ));
    assert!(store.compact_seams_of(PREFIX)?.is_empty());

    let served = served(&store, PREFIX)?;
    assert_eq!(vec![(0, 50), (50, 100), (100, 200)], offsets(&served));
    assert_eq!((1, 3), (served[0].0, served[1].0));

    Ok(())
}

/// A segment stepped over is never overlapped by the run (DEV-692): `[0, 2]`
/// would hold `[100, 120)` above segment 1, which holds it too, so the run is
/// `[1, 2]`, the one a sequence-contiguous walk finds.
#[tokio::test]
async fn selection_never_joins_what_overlaps_a_stepped_over_segment() -> Result<()> {
    let _guard = init_tracing()?;

    let bucket = InMemory::new();
    let store = new_store(&bucket);
    create_topic(&store, &[]).await?;

    put_segment(&store, &bucket, 0, 0, batch(50)?).await?;
    put_segment(&store, &bucket, 1, 100, batch(50)?).await?;
    put_segment(&store, &bucket, 2, 50, batch(70)?).await?;
    put_segment(&store, &bucket, 3, 150, batch(50)?).await?;
    store.refresh_prefix_index_forced(PREFIX).await?;

    assert_eq!(vec![1, 2], selected(&store)?);

    Ok(())
}

/// Write segment `seq` out of band with one region per `(partition, base,
/// records)`.
async fn put_regions(
    store: &DynoStore,
    bucket: &InMemory,
    seq: u64,
    regions: &[(i32, i64, usize)],
) -> Result<()> {
    let regions = regions
        .iter()
        .map(|&(partition, base, records)| {
            batch(records).map(|batch| (Topition::new(TOPIC, partition), base, vec![batch]))
        })
        .collect::<Result<Vec<_>>>()?;

    let (payload, _footer) = store.encode_segment_v3(&regions, 1, seq)?;
    let path = Path::from(format!(
        "clusters/{CLUSTER}/prefixes/{PREFIX}/segments/{seq:0>20}.seg"
    ));
    _ = bucket.put(&path, payload).await?;

    Ok(())
}

/// A segment holding offsets the run holds is never stepped over (DEV-692),
/// even when another of its partitions is disjoint: the merged segment would
/// shadow it. Segment 1 overlaps `[40, 50)` of partition 0 and sits above
/// partition 1's, so the run is `[1, 2]`, never `[0, 2]`.
#[tokio::test]
async fn selection_never_steps_over_what_overlaps_the_run() -> Result<()> {
    let _guard = init_tracing()?;

    let bucket = InMemory::new();
    let store = new_store(&bucket);
    create_topic(&store, &[]).await?;

    put_regions(&store, &bucket, 0, &[(0, 0, 50), (1, 0, 50)]).await?;
    put_regions(&store, &bucket, 1, &[(0, 40, 10), (1, 100, 50)]).await?;
    put_regions(&store, &bucket, 2, &[(1, 50, 50)]).await?;
    put_regions(&store, &bucket, 3, &[(1, 150, 50)]).await?;
    store.refresh_prefix_index_forced(PREFIX).await?;

    assert_eq!(vec![1, 2], selected(&store)?);

    Ok(())
}

/// A stepped-over segment the run grows up to is merged after all: `[0, 1,
/// 2]`, as before DEV-692, not `[0, 2]`.
#[tokio::test]
async fn selection_folds_back_what_the_run_grows_up_to() -> Result<()> {
    let _guard = init_tracing()?;

    let bucket = InMemory::new();
    let store = new_store(&bucket);
    create_topic(&store, &[]).await?;

    put_segment(&store, &bucket, 0, 0, batch(50)?).await?;
    put_segment(&store, &bucket, 1, 100, batch(50)?).await?;
    put_segment(&store, &bucket, 2, 50, batch(50)?).await?;
    put_segment(&store, &bucket, 3, 150, batch(50)?).await?;
    store.refresh_prefix_index_forced(PREFIX).await?;

    assert_eq!(vec![0, 1, 2], selected(&store)?);

    Ok(())
}

/// A gap this replica's index has no segment for, but the bucket does, is
/// not a hole (DEV-692): the refusal relists the prefix, finds the segment,
/// and selects again instead of logging `missing` and learning a seam.
///
/// Segment 1 lands after the store indexed 0, 2 and 3, below its listing
/// cursor, the shape of a create that finished late. Its offsets read as a
/// hole to the index, and the run `[0, 2]` was refused and seamed for good.
#[tokio::test]
async fn a_gap_the_index_lacks_is_relisted_before_it_is_refused() -> Result<()> {
    let _guard = init_tracing()?;

    let bucket = InMemory::new();
    let store = new_store(&bucket);
    create_topic(&store, &[]).await?;

    put_segment(&store, &bucket, 0, 0, batch(50)?).await?;
    put_segment(&store, &bucket, 2, 100, batch(50)?).await?;
    put_segment(&store, &bucket, 3, 150, batch(50)?).await?;
    store.refresh_prefix_index_forced(PREFIX).await?;

    put_segment(&store, &bucket, 1, 50, batch(50)?).await?;

    assert!(matches!(
        store.compact_prefix_segments(PREFIX).await?,
        CompactRun::Retry,
    ));
    assert!(store.compact_seams_of(PREFIX)?.is_empty());

    assert!(matches!(
        store.compact_prefix_segments(PREFIX).await?,
        CompactRun::Merged(3),
    ));

    let served = served(&store, PREFIX)?;
    assert_eq!(vec![(0, 150), (150, 200)], offsets(&served));

    Ok(())
}

/// Key compaction does not open a gap in the tiling (#594), so a gap on a
/// compacted topic is not one it made, and fusing across it would shift
/// offsets exactly as on any other topic.
///
/// The per-key pass keeps every batch's offset span — a stripped batch keeps
/// its `last_offset_delta` (#175) — so after it removes a record the regions
/// still tile `[0, 8)`. What it does do is rewrite segment 1 at a fresh high
/// sequence, the shape of a merged segment, and selection steers around that
/// rather than refusing the run.
#[tokio::test]
async fn a_per_key_rewrite_keeps_the_tiling_whole() -> Result<()> {
    let _guard = init_tracing()?;

    let bucket = InMemory::new();
    let store = new_store(&bucket);
    create_topic(&store, &[("cleanup.policy", "compact")]).await?;

    put_segment_in(&store, &bucket, TOPIC, 0, 0, keyed(&["x", "y"])?).await?;
    put_segment_in(&store, &bucket, TOPIC, 1, 2, keyed(&["a", "a"])?).await?;
    put_segment_in(&store, &bucket, TOPIC, 2, 4, keyed(&["c", "d"])?).await?;
    put_segment_in(&store, &bucket, TOPIC, 3, 6, keyed(&["e", "f"])?).await?;
    store.refresh_prefix_index_forced(TOPIC).await?;

    assert_eq!(1, store.compact_prefix_per_key(TOPIC).await?);

    let rewritten = served(&store, TOPIC)?;
    assert_eq!(vec![(0, 2), (2, 4), (4, 6), (6, 8)], offsets(&rewritten));
    assert!(rewritten[1].0 > 3);

    assert!(matches!(
        store.compact_prefix_segments(TOPIC).await?,
        CompactRun::Merged(2),
    ));
    assert!(store.compact_seams_of(TOPIC)?.is_empty());
    assert_eq!(
        vec![(0, 2), (2, 4), (4, 8)],
        offsets(&served(&store, TOPIC)?)
    );

    Ok(())
}

/// Partitions, and segments per partition, of [`put_interleaved`].
const PARTITIONS: i32 = 16;
const ROUNDS: usize = 20;

/// One small segment per partition per round, the rounds in shuffled offset
/// order: the production shape, where merges have moved offsets to fresh
/// sequences and almost no segment extends the ones before it. `holed`
/// partitions lose the offsets `[50, 60)`.
async fn put_interleaved(store: &DynoStore, bucket: &InMemory, holed: &[i32]) -> Result<()> {
    let mut seq = 0;

    for round in (0..ROUNDS).map(|round| round * 7 % ROUNDS) {
        for partition in 0..PARTITIONS {
            if round != 5 || !holed.contains(&partition) {
                put_regions(store, bucket, seq, &[(partition, round as i64 * 10, 10)]).await?;
                seq += 1;
            }
        }
    }

    Ok(())
}

/// The live segments of [`PREFIX`], as `[from, to)` per partition.
fn live(store: &DynoStore) -> Result<Vec<Vec<(i32, i64, i64)>>> {
    let index = store.prefixes.index()?;
    Ok(index
        .get(PREFIX)
        .map(|entry| {
            entry
                .segments
                .values()
                .map(|cached| {
                    cached
                        .footer
                        .entries
                        .iter()
                        .map(|e| (e.partition, e.base_offset, e.base_offset + e.record_count))
                        .collect()
                })
                .collect()
        })
        .unwrap_or_default())
}

/// Drain [`put_interleaved`] with `holed` partitions; the segments left.
async fn drained(holed: &[i32]) -> Result<Vec<Vec<(i32, i64, i64)>>> {
    let bucket = InMemory::new();
    let store = new_store(&bucket);
    create_topic(&store, &[]).await?;
    put_interleaved(&store, &bucket, holed).await?;
    _ = store.drain_compact_prefix(PREFIX).await;

    let left = live(&store)?;

    // A restart has forgotten the holes, and finds nothing more to merge.
    let restarted = new_store(&bucket);
    _ = restarted.drain_compact_prefix(PREFIX).await;
    assert_eq!(left.len(), live(&restarted)?.len());

    Ok(left)
}

/// One permanent hole does not turn step-over off for the prefix (DEV-1129):
/// it costs the segments its own partition is split into, not one per segment
/// of every other partition, and nothing merged spans it.
#[tokio::test]
async fn a_hole_bounds_runs_only_where_it_is() -> Result<()> {
    let _guard = init_tracing()?;

    let whole = drained(&[]).await?.len();
    let holed = drained(&[3]).await?;

    assert!(
        holed.len() <= whole + 2,
        "{} segments with a hole, {whole} without",
        holed.len()
    );
    assert!(
        holed
            .iter()
            .flatten()
            .all(|&(partition, from, to)| partition != 3 || to <= 50 || from >= 60)
    );

    Ok(())
}

/// Every hole of the prefix is learned from the first refusal (DEV-1129), so a
/// restart on a prefix with thousands does not fetch and refuse a run for each.
#[tokio::test]
async fn one_refusal_learns_every_hole_of_the_prefix() -> Result<()> {
    let _guard = init_tracing()?;

    let bucket = InMemory::new();
    let store = new_store(&bucket);
    create_topic(&store, &[]).await?;
    put_interleaved(&store, &bucket, &[1, 3, 8]).await?;

    assert!(matches!(
        store.compact_prefix_segments(PREFIX).await?,
        CompactRun::Retry,
    ));
    assert_eq!(
        [1, 3, 8]
            .map(|partition| ((Substream::Name(TOPIC.into()), partition), vec![(50, 60)]))
            .into_iter()
            .collect::<BTreeMap<_, _>>(),
        store.compact_holes_of(PREFIX)?,
    );

    loop {
        match store.compact_prefix_segments(PREFIX).await? {
            CompactRun::Merged(_) => {}
            CompactRun::Drained => break,
            CompactRun::Retry => panic!("a known hole was refused again"),
        }
    }

    Ok(())
}

/// A hole that opens after the others were learned is still met and refused
/// (#594), not stepped over as if it were known.
#[tokio::test]
async fn a_new_hole_is_refused_beside_a_known_one() -> Result<()> {
    let _guard = init_tracing()?;

    let bucket = InMemory::new();
    let store = new_store(&bucket);
    create_topic(&store, &[]).await?;

    put_gap(&store, &bucket).await?;
    put_segment(&store, &bucket, 2, 150, batch(50)?).await?;
    assert!(matches!(
        store.compact_prefix_segments(PREFIX).await?,
        CompactRun::Retry,
    ));

    put_segment(&store, &bucket, 3, 300, batch(50)?).await?;
    put_segment(&store, &bucket, 4, 350, batch(50)?).await?;
    store.refresh_prefix_index_forced(PREFIX).await?;

    assert_eq!(vec![0, 3], selected(&store)?);
    assert!(matches!(
        store.compact_prefix_segments(PREFIX).await?,
        CompactRun::Retry,
    ));
    assert_eq!(
        vec![vec![GAP, (200, 300)]],
        store
            .compact_holes_of(PREFIX)?
            .into_values()
            .collect::<Vec<_>>(),
    );
    assert_eq!(vec![1, 2], selected(&store)?);

    Ok(())
}

/// A hole is forgotten once nothing is served below it: retention took the
/// segments it separated from the rest.
#[tokio::test]
async fn a_hole_is_pruned_with_what_was_below_it() -> Result<()> {
    let _guard = init_tracing()?;

    let bucket = InMemory::new();
    let store = new_store(&bucket);
    create_topic(&store, &[]).await?;

    put_gap(&store, &bucket).await?;
    put_segment(&store, &bucket, 2, 150, batch(50)?).await?;
    _ = store.compact_prefix_segments(PREFIX).await?;

    store.prune_compact_holes(PREFIX)?;
    assert_eq!(1, store.compact_holes_of(PREFIX)?.len());

    store.index_prune(PREFIX, &[0])?;
    store.prune_compact_holes(PREFIX)?;
    assert!(store.compact_holes_of(PREFIX)?.is_empty());

    Ok(())
}
