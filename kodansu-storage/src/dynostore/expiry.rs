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

//! What retention may delete from a shared prefix when its topics do not agree
//! on `retention.ms` (DEV-1128): each slice is judged by its own topic, and a
//! slice that outlives its segment is carved into a segment of its own first.
//!
//! One retain-forever topic used to hold every segment of its prefix, because
//! the longest `retention.ms` applied to all of them. Judging each segment by
//! the topics in it is not enough on its own: retention only trims the head of
//! a sub-stream (#471), so one retained slice low in the log blocks every
//! co-tenant above it, and through them the whole prefix.

use std::str::FromStr;

use super::compaction::retention_age_ms;
use super::*;

/// Whose `retention.ms` decides when a shared segment expires (DEV-1128).
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum RetentionScope {
    /// The longest among the prefix's topics, for every segment (#61).
    Prefix,

    /// As [`Self::Prefix`], while reporting per prefix what [`Self::Topic`]
    /// would delete. The default: the first pass under `Topic` permanently
    /// deletes whatever backlog the longest retention has been holding.
    #[default]
    DryRun,

    /// Each topic's own, carving out the slices that outlive their segment.
    Topic,
}

impl FromStr for RetentionScope {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "prefix" => Ok(Self::Prefix),
            "dry-run" => Ok(Self::DryRun),
            "topic" => Ok(Self::Topic),
            otherwise => Err(Error::Message(format!(
                "retention_scope: {otherwise:?} is not one of prefix, dry-run, topic"
            ))),
        }
    }
}

/// The `retention.ms` of every live topic, with the id of the incarnation it
/// belongs to. `i64::MAX` is retain-forever, and what a compact-only topic has.
pub(super) type TopicRetentions = BTreeMap<String, (Uuid, i64)>;

/// The timestamps below which the records of one prefix are expired.
#[derive(Clone, Debug)]
pub(super) struct RetentionThresholds {
    topics: Arc<TopicRetentions>,
    now_ms: i64,

    /// The threshold of the prefix's longest retention: the lowest one.
    pub(super) longest: i64,

    /// The threshold of the prefix's shortest retention: the highest one.
    pub(super) shortest: i64,
}

impl From<i64> for RetentionThresholds {
    /// One threshold for every topic.
    fn from(threshold_ms: i64) -> Self {
        Self {
            topics: Arc::default(),
            now_ms: 0,
            longest: threshold_ms,
            shortest: threshold_ms,
        }
    }
}

impl RetentionThresholds {
    pub(super) fn new(
        topics: Arc<TopicRetentions>,
        now_ms: i64,
        longest_ms: i64,
        shortest_ms: i64,
    ) -> Self {
        Self {
            topics,
            now_ms,
            longest: now_ms.saturating_sub(longest_ms),
            shortest: now_ms.saturating_sub(shortest_ms),
        }
    }

    /// The threshold of the topic `entry` belongs to.
    ///
    /// A slice whose topic is gone, or belongs to an earlier incarnation of the
    /// name (#442), has no retention anyone can still state. It keeps the
    /// prefix's longest, which is what it had before DEV-1128: never deleted
    /// earlier than it would have been, and carved like any other slice that
    /// outlives its segment, so it holds nothing else back.
    fn of(&self, entry: &SubstreamEntry) -> i64 {
        self.topics
            .get(entry.topic.as_ref())
            .filter(|(id, _)| entry.topic_id.is_none_or(|topic_id| topic_id == *id))
            .map_or(self.longest, |(_, retention_ms)| {
                self.now_ms.saturating_sub(*retention_ms)
            })
    }

    /// The threshold of the shortest retention among the topics in `footer`.
    /// A compaction claim holds none, and ages by the longest.
    fn shortest_in(&self, footer: &SegmentFooter) -> i64 {
        footer
            .entries
            .iter()
            .map(|entry| self.of(entry))
            .max()
            .unwrap_or(self.longest)
    }

    /// Whether every record of `cached` is past the shortest retention in it:
    /// the segment is deleted, or carved, from then on and not before. Waiting
    /// for the long-retention slices to be that old too is what keeps a pass
    /// from rewriting segments at the tail.
    pub(super) fn is_due(&self, cached: &CachedSegment) -> bool {
        retention_age_ms(cached) < self.shortest_in(&cached.footer)
    }

    /// Whether `entry`, held by `cached`, is past its own topic's retention.
    pub(super) fn is_expired(&self, cached: &CachedSegment, entry: &SubstreamEntry) -> bool {
        let age_ms = if entry.max_timestamp > 0 {
            entry.max_timestamp
        } else {
            retention_age_ms(cached)
        };

        age_ms < self.of(entry)
    }

    /// Whether `cached` is only still there because all of its topics outlive
    /// the prefix's shortest retention: a carved segment, or one like it.
    /// Merging it with a segment that is not would put its slices back under
    /// short-retention ones.
    pub(super) fn is_outlived(&self, cached: &CachedSegment) -> bool {
        !cached.footer.entries.is_empty()
            && retention_age_ms(cached) < self.shortest
            && self.shortest_in(&cached.footer) < self.shortest
    }

    /// Whether the prefix's topics disagree on their retention.
    pub(super) fn is_mixed(&self) -> bool {
        self.longest < self.shortest
    }
}

/// One region of a segment: its sub-stream, and its base offset.
type Region = (SubstreamKey, i64);

/// What one expiry pass over a prefix would do.
#[derive(Debug, Default)]
pub(super) struct ExpiryPlan {
    /// The segments to delete, ascending. Those in `carve` only once carved.
    pub(super) expirable: BTreeSet<u64>,

    /// The regions to copy out of a segment before it may be deleted.
    pub(super) carve: BTreeMap<u64, BTreeSet<Region>>,

    /// Every partition with a slice in an expirable segment.
    pub(super) affected: BTreeSet<(Substream, String, i32)>,

    /// The age of the oldest segment the plan leaves behind.
    pub(super) surviving_oldest_ms: Option<i64>,

    /// Region bytes in `expirable`, less those `carve` keeps.
    pub(super) bytes: u64,
}

/// One region of a sub-stream's fenced view, as the plan walks it.
struct Slice {
    seq: u64,
    base_offset: i64,
    expired: bool,
    /// Whether it may be carved: its topic outlives the segment, and it is
    /// served whole. A clipped region (#461) shares offsets with another
    /// segment, and a copy at a new sequence would change which one serves them.
    carvable: bool,
}

/// What a segment contributes to the plan, read under the index lock.
struct Candidate {
    age_ms: i64,
    due: bool,
    bytes: u64,
    ends: Vec<(Substream, String, i32, i64)>,
}

impl DynoStore {
    /// Segments one pass carves per prefix. A carve is a GET and three small
    /// writes, so this is about a minute of a pass that also has to compact.
    /// Whatever is left is carved by the next one: a segment that was carved
    /// but could not be deleted yet is not carved again.
    const MAX_CARVES_PER_PASS: usize = 256;

    /// The thresholds this deployment applies out of the ones its topics ask
    /// for: theirs under [`RetentionScope::Topic`], the longest otherwise.
    pub(super) fn applied_thresholds(
        &self,
        thresholds: &RetentionThresholds,
    ) -> RetentionThresholds {
        match self.tuning.retention_scope {
            RetentionScope::Topic => thresholds.clone(),
            RetentionScope::Prefix | RetentionScope::DryRun => thresholds.longest.into(),
        }
    }

    /// Decide what `prefix` may give up, from the cached footers alone.
    ///
    /// A segment is expirable once it is due and every slice in it is either
    /// past its topic's retention with nothing kept below it (#471), or no
    /// longer served from this segment. With `carving`, a slice kept only by a
    /// longer retention goes to [`ExpiryPlan::carve`] instead of holding the
    /// segment. A segment below its truncation floors (#176) is expirable
    /// whatever its age.
    ///
    /// Under one threshold for the whole prefix no slice of a due segment is
    /// unexpired, so nothing is ever carved.
    pub(super) fn plan_expiry(
        &self,
        prefix: &str,
        thresholds: &RetentionThresholds,
        carving: bool,
    ) -> Result<ExpiryPlan> {
        let quarantined = self.quarantined_segments_of(prefix)?;

        // The floors are read after this lock is released: `cached_truncate`
        // takes the `watermarks` and `truncate_floors` locks, and nesting them
        // under `prefix_index` would set up a lock-order hazard (#176).
        let candidates: BTreeMap<u64, Candidate> = {
            let index = self.prefixes.index()?;

            index
                .get(prefix)
                .map(|entry| {
                    entry
                        .segments
                        .iter()
                        .map(|(seq, cached)| {
                            let entries = &cached.footer.entries;
                            let whole = entries
                                .iter()
                                .all(|entry| thresholds.is_expired(cached, entry));

                            (
                                *seq,
                                Candidate {
                                    age_ms: retention_age_ms(cached),
                                    due: thresholds.is_due(cached)
                                        && (whole || !quarantined.contains(seq)),
                                    bytes: entries.iter().map(|entry| entry.byte_len).sum(),
                                    ends: entries
                                        .iter()
                                        .map(|entry| {
                                            (
                                                entry.substream(),
                                                entry.topic.to_string(),
                                                entry.partition,
                                                entry.base_offset + entry.record_count,
                                            )
                                        })
                                        .collect(),
                                },
                            )
                        })
                        .collect()
                })
                .unwrap_or_default()
        };

        let mut truncated: BTreeSet<u64> = BTreeSet::new();
        for (seq, candidate) in &candidates {
            if self.is_truncated(&candidate.ends)? {
                _ = truncated.insert(*seq);
            }
        }

        let mut due: BTreeSet<u64> = candidates
            .iter()
            .filter(|(seq, candidate)| candidate.due && !truncated.contains(seq))
            .map(|(seq, _)| *seq)
            .collect();

        let carve = if due.is_empty() {
            BTreeMap::new()
        } else {
            let substreams: BTreeSet<SubstreamKey> = candidates
                .values()
                .flat_map(|candidate| &candidate.ends)
                .map(|(substream, _, partition, _)| (substream.clone(), *partition))
                .collect();

            let mut orders = Vec::with_capacity(substreams.len());
            for key in substreams {
                let order = self.served_slices(prefix, &key, thresholds)?;
                orders.push((key, order));
            }

            Self::trim_heads(&orders, &truncated, &mut due, carving)
        };

        let mut plan = ExpiryPlan::default();

        for (seq, candidate) in candidates {
            if due.contains(&seq) || truncated.contains(&seq) {
                _ = plan.expirable.insert(seq);
                plan.bytes += candidate.bytes;
                plan.affected.extend(
                    candidate
                        .ends
                        .into_iter()
                        .map(|(substream, topic, partition, _)| (substream, topic, partition)),
                );
            } else {
                plan.surviving_oldest_ms = Some(
                    plan.surviving_oldest_ms
                        .map_or(candidate.age_ms, |oldest| oldest.min(candidate.age_ms)),
                );
            }
        }

        if !carve.is_empty() {
            let index = self.prefixes.index()?;
            let segments = index.get(prefix).map(|entry| &entry.segments);

            let kept: u64 = carve
                .iter()
                .filter_map(|(seq, regions)| Some((segments?.get(seq)?, regions)))
                .flat_map(|(cached, regions)| {
                    cached.footer.entries.iter().filter(|entry| {
                        regions.contains(&((entry.substream(), entry.partition), entry.base_offset))
                    })
                })
                .map(|entry| entry.byte_len)
                .sum();

            plan.bytes = plan.bytes.saturating_sub(kept);
        }

        plan.carve = carve;

        Ok(plan)
    }

    /// Whether every slice in `ends` ends at or below its truncation floor
    /// (#176), so the segment holds only logically deleted records.
    ///
    /// From the in-process floors only, no request: an unknown floor makes the
    /// slice look live and defers the reclaim until this process has read that
    /// partition's watermark. Age still bounds the debt.
    fn is_truncated(&self, ends: &[(Substream, String, i32, i64)]) -> Result<bool> {
        for (_, topic, partition, end) in ends {
            let tp = Topition::new(topic.as_str(), *partition);
            if self.cached_truncate(&tp)?.is_none_or(|floor| floor < *end) {
                return Ok(false);
            }
        }

        Ok(!ends.is_empty())
    }

    /// The fenced view of one sub-stream in offset order, with what the plan
    /// needs to know of each region. Resolved once per plan: nothing the plan
    /// does changes the index, and the view is a scan of the sub-stream.
    fn served_slices(
        &self,
        prefix: &str,
        (substream, partition): &SubstreamKey,
        thresholds: &RetentionThresholds,
    ) -> Result<Vec<Slice>> {
        let fenced = self.valid_substream_segments(prefix, substream, *partition)?;
        let index = self.prefixes.index()?;
        let segments = index.get(prefix).map(|entry| &entry.segments);

        Ok(fenced
            .into_iter()
            .filter_map(|fenced| {
                let cached = segments?.get(&fenced.seq)?;

                Some(Slice {
                    seq: fenced.seq,
                    base_offset: fenced.entry.base_offset,
                    expired: thresholds.is_expired(cached, &fenced.entry),
                    carvable: !fenced.is_clipped()
                        && thresholds.of(&fenced.entry) < thresholds.shortest_in(&cached.footer),
                })
            })
            .collect())
    }

    /// Reduce `due` to the segments whose going only ever trims the head of a
    /// sub-stream, and return the regions to carve out of them first.
    ///
    /// Age alone must not expire a slice out of the **middle** of an offset
    /// space (#471, the 08-31 loss): retention is keyed on record timestamps,
    /// and where offset order and timestamp order disagree — a CDC backfill
    /// stamping source timestamps — an all-old segment can sit between two that
    /// survive. Kafka's `deleteOldSegments` stops at the first segment it
    /// keeps, and so does each walk here.
    ///
    /// A slice that stays is carved when only its longer retention keeps it,
    /// and otherwise keeps its whole segment, which then blocks what is above
    /// it in every other sub-stream it holds — hence the fixpoint. A slice that
    /// is superseded is not in the fenced view and neither blocks nor is
    /// blocked: another segment answers for its offsets.
    fn trim_heads(
        orders: &[(SubstreamKey, Vec<Slice>)],
        truncated: &BTreeSet<u64>,
        due: &mut BTreeSet<u64>,
        carving: bool,
    ) -> BTreeMap<u64, BTreeSet<Region>> {
        let mut carve: BTreeMap<u64, BTreeSet<Region>> = BTreeMap::new();

        loop {
            let mut demoted = false;

            for (key, order) in orders {
                let mut blocked = false;

                for slice in order {
                    if truncated.contains(&slice.seq) {
                        continue;
                    }

                    if due.contains(&slice.seq) {
                        if slice.expired && !blocked {
                            continue;
                        }

                        if carving && slice.carvable {
                            _ = carve
                                .entry(slice.seq)
                                .or_default()
                                .insert((key.clone(), slice.base_offset));
                        } else {
                            demoted |= due.remove(&slice.seq);
                        }
                    }

                    blocked = true;
                }
            }

            if !demoted {
                break;
            }
        }

        carve.retain(|seq, _| due.contains(seq));
        carve
    }

    /// Copy the long-retention slices of `prefix`'s due segments into segments
    /// of their own, returning the claims those creates left behind.
    ///
    /// Nothing is deleted here. The caller plans again from the index the
    /// copies are now in, and a segment is only expirable then if every slice
    /// it was still serving is served from somewhere else: that second plan,
    /// not this one, is what authorises the delete.
    ///
    /// Planned over a fresh listing of the whole prefix, since this decides
    /// from what other segments serve and an index entry for a segment a peer
    /// has retired serves nothing.
    pub(super) async fn carve_outlived_slices(
        &self,
        prefix: &str,
        thresholds: &RetentionThresholds,
    ) -> Result<Vec<u64>> {
        self.index_invalidate(prefix)?;
        self.refresh_prefix_index_forced(prefix).await?;

        let carve = self.plan_expiry(prefix, thresholds, true)?.carve;
        let mut claims = Vec::new();

        for (seq, regions) in carve.into_iter().take(Self::MAX_CARVES_PER_PASS) {
            _ = self.acquire_compaction_lease(prefix).await?;

            match self.carve_segment(prefix, seq, &regions).await {
                Ok(Some(carved)) => claims.push(Self::claim_of(carved)),
                Ok(None) => {}
                Err(Error::CorruptSegment(region)) => {
                    _ = self.quarantine_segment(&region)?;
                }
                Err(err) => return Err(err),
            }
        }

        if !claims.is_empty() {
            SEGMENTS_CARVED.add(
                claims.len() as u64,
                &[KeyValue::new("prefix", prefix.to_owned())],
            );
        }

        Ok(claims)
    }

    /// Write `regions` of segment `seq` as a new segment, and index it. `None`
    /// when the segment was gone, or could not be copied faithfully.
    ///
    /// One segment in, one out, under the original's writer epoch: with the same
    /// offsets and a higher sequence the copy wins the overlap until the
    /// original is deleted, exactly as a per-key rewrite does (#175). The
    /// batches are carried as they are, so offsets, timestamps and producer
    /// coordinates do not change, and the region boundaries are kept so that
    /// each region is superseded by exactly one other.
    async fn carve_segment(
        &self,
        prefix: &str,
        seq: u64,
        regions: &BTreeSet<Region>,
    ) -> Result<Option<u64>> {
        let Some(objects) = self.fetch_segment_objects(prefix, [seq]).await? else {
            return Ok(None);
        };

        let Some(CachedSegment {
            footer,
            last_modified_ms,
        }) = self
            .prefixes
            .index()?
            .get(prefix)
            .and_then(|entry| entry.segments.get(&seq))
            .cloned()
        else {
            return Ok(None);
        };

        let held: BTreeMap<Region, &SubstreamEntry> = footer
            .entries
            .iter()
            .map(|entry| {
                (
                    ((entry.substream(), entry.partition), entry.base_offset),
                    entry,
                )
            })
            .filter(|(region, _)| regions.contains(region))
            .collect();

        let topics: BTreeMap<&SubstreamKey, &Arc<str>> = held
            .iter()
            .map(|((key, _), entry)| (key, &entry.topic))
            .collect();

        let mut substreams = Vec::with_capacity(held.len());
        for (key, topic) in topics {
            let (substream, partition) = key;

            for (_, base_offset, batches) in
                self.decode_fenced_regions(prefix, substream, *partition, &objects)?
            {
                if held.contains_key(&(key.clone(), base_offset)) {
                    substreams.push(SubstreamWrite {
                        topition: Topition::new(topic.as_ref(), *partition),
                        substream: substream.clone(),
                        base_offset,
                        batches,
                    });
                }
            }
        }

        let nonce = rng().random::<u64>();
        let (payload, carved) = self.encode_segment_indexed(
            &substreams,
            footer.writer_epoch.max(0),
            nonce,
            self.tuning.segment_format_version,
        )?;

        let copied: BTreeMap<Region, i64> = carved
            .entries
            .iter()
            .map(|entry| {
                (
                    ((entry.substream(), entry.partition), entry.base_offset),
                    entry.record_count,
                )
            })
            .collect();

        if copied.len() != regions.len()
            || held
                .iter()
                .any(|(region, entry)| copied.get(region) != Some(&entry.record_count))
        {
            error!(
                prefix,
                seq, "not carving a segment whose copy does not hold the same offsets"
            );
            _ = self.quarantine_seq(prefix, seq)?;
            return Ok(None);
        }

        let created = self
            .assign_and_create_segment(prefix, payload, nonce, SegmentCreateRole::Compaction)
            .await?;
        self.index_insert(prefix, created, carved, last_modified_ms)?;

        debug!(
            prefix,
            seq,
            created,
            regions = regions.len(),
            "carved long-retention slices"
        );

        Ok(Some(created))
    }

    /// Report what [`RetentionScope::Topic`] would delete from `prefix` now, and
    /// how many segments it would carve first. Deletes nothing.
    pub(super) async fn report_expiry_dry_run(
        &self,
        prefix: &str,
        thresholds: &RetentionThresholds,
    ) -> Result<ExpiryPlan> {
        self.refresh_prefix_index(prefix).await?;
        let plan = self.plan_expiry(prefix, thresholds, true)?;

        let attributes = [KeyValue::new("prefix", prefix.to_owned())];
        EXPIRY_DRY_RUN_SEGMENTS.record(plan.expirable.len() as u64, &attributes);
        EXPIRY_DRY_RUN_BYTES.record(plan.bytes, &attributes);
        EXPIRY_DRY_RUN_CARVES.record(plan.carve.len() as u64, &attributes);

        info!(
            prefix,
            segments = plan.expirable.len(),
            bytes = plan.bytes,
            carves = plan.carve.len(),
            "retention_scope=topic would expire"
        );

        Ok(plan)
    }
}
