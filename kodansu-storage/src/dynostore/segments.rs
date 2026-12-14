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

//! Segment objects: how they are named, the durable sequence floor (#77), the
//! era epoch (#92), and the create-only CAS that assigns the next sequence.

use super::*;

/// A compaction claim this process won (DEV-662): its name, and the footer to
/// index it under once the merged segment behind it is decided.
struct CompactionClaim {
    seq: u64,
    footer: SegmentFooter,
}

impl SegmentCreateRole {
    pub(super) fn as_str(self) -> &'static str {
        match self {
            Self::Compaction => "compaction",
            Self::CompactionClaim => "compaction_claim",
        }
    }
}

impl DynoStore {
    /// The segment sequence a listed object's name encodes, or `None` for a name
    /// that is not one.
    ///
    /// Shared by the incremental refresh and the reconciling pass (#408) so the
    /// two cannot disagree about which listed objects are segments — a
    /// reconciler that parsed one name differently from the refresher would drop
    /// live entries.
    ///
    /// It is also what would reject an ADLS Gen2 directory entry, and it has
    /// never had to. An undelimited `List Blobs` on a hierarchical-namespace
    /// account returns directories alongside blobs, but a `segments/` directory
    /// has no directory children — [`Self::segment_location`] appends
    /// `{seq:0>20}.seg` with no `/` — so the listing is all files. Observed on a
    /// real HNS account (#417), where the level *above* returns two directory
    /// entries and `segments/` returns none. `object_store` filters
    /// `ResourceType == "directory"` in any case; that filter is load-bearing
    /// only for a layout that nests below a listing prefix.
    pub(super) fn segment_seq_of(location: &Path) -> Option<u64> {
        let name = location.parts().next_back()?;
        let name = name.as_ref();

        if name.len() < 20 {
            return None;
        }

        u64::from_str(&name[0..20]).ok()
    }

    /// The `segments/` listing prefix for a connector prefix (#57).
    pub(super) fn segment_prefix(&self, prefix: &str) -> Path {
        Path::from(format!(
            "clusters/{}/prefixes/{}/segments/",
            self.identity.cluster, prefix,
        ))
    }

    /// The object name of the `seq`-th segment under a connector prefix (#57).
    /// The zero-padded sequence makes the name monotonic and, written
    /// create-only, the ordering authority (as `{offset}.batch` is for #50).
    ///
    /// **The name must not contain a `/` below [`Self::segment_prefix`], and that
    /// is a portability constraint rather than a style choice (#421).** On an
    /// ADLS Gen2 account with hierarchical namespace enabled, `/` sorts
    /// **lowest** — below `-` (0x2D) and `.` (0x2E), which is the opposite of
    /// ASCII, and both of which a Kafka topic name admits. Observed on a real
    /// HNS account (#417): `a/b`, `a-b`, `a.b`, `a0b` comes back in exactly that
    /// order, where S3 and GCS return `a-b`, `a.b`, `a/b`, `a0b`.
    ///
    /// Today nothing is exposed to it. `segment_prefix` runs to `…/segments/`
    /// and this appends `{seq:0>20}.seg`, so every key a `scan_from` returns
    /// shares the full prefix and the remainder has no `/` in it — there is
    /// nothing for the rule to reorder. A layout that nested below the listing
    /// prefix and relied on ordering across the separator would be correct on
    /// S3 and silently wrong on ADLS, and `scan_from` is where that lands:
    /// [`Self::refresh_prefix_index_inner`] resumes from the highest sequence it
    /// knows, so a reordering means it resumes from the wrong place and misses
    /// segments rather than erroring.
    ///
    /// The same property is why an HNS `segments/` listing contains no directory
    /// entries — see [`Self::segment_seq_of`].
    pub(super) fn segment_location(&self, prefix: &str, seq: u64) -> Path {
        Path::from(format!(
            "clusters/{}/prefixes/{}/segments/{:0>20}.seg",
            self.identity.cluster, prefix, seq,
        ))
    }

    /// Where a merged segment's payload waits to be copied to its sequence name
    /// (DEV-662) — see [`Self::assign_and_create_segment`].
    ///
    /// Outside [`Self::segment_prefix`], so no incremental listing, reconcile,
    /// fetch or `kodansu audit` walk ever meets it, and the external readers'
    /// contract (`docs/virtual-topics-format.md`) is untouched. Named by the
    /// merge's nonce, so two compactors — a lease holder and a stale one — never
    /// write the same staging object.
    pub(super) fn staging_location(&self, prefix: &str, nonce: u64) -> Path {
        Path::from(format!(
            "clusters/{}/prefixes/{}/staging/{:016x}.staged",
            self.identity.cluster, prefix, nonce,
        ))
    }

    /// The listing prefix of [`Self::staging_location`].
    pub(super) fn staging_prefix(&self, prefix: &str) -> Path {
        Path::from(format!(
            "clusters/{}/prefixes/{}/staging/",
            self.identity.cluster, prefix,
        ))
    }

    /// The cached next segment sequence for `prefix`, if known to this process.
    pub(super) fn cached_seq(&self, prefix: &str) -> Result<Option<u64>> {
        self.prefixes.seq(prefix)
    }

    /// Advance the cached next-segment-sequence hint. Monotonic, like
    /// [`Self::set_high`]: a sequence is never reused.
    pub(super) fn set_seq(&self, prefix: &str, next: u64) -> Result<()> {
        self.prefixes.set_seq(prefix, next)
    }

    /// The durable sequence-floor object for `prefix` (#77).
    pub(super) fn seq_floor_location(&self, prefix: &str) -> Path {
        Path::from(format!(
            "clusters/{}/prefixes/{}/seq-floor.json",
            self.identity.cluster, prefix,
        ))
    }

    /// Read the persisted next-sequence floor for `prefix` (#77); `0` when absent.
    pub(super) async fn read_seq_floor(&self, prefix: &str) -> Result<u64> {
        match self
            .object_store
            .get(&self.seq_floor_location(prefix))
            .await
        {
            Ok(result) => {
                Ok(serde_json::from_slice::<SeqFloor>(&result.bytes().await?)?.next_seq_floor)
            }
            Err(object_store::Error::NotFound { .. }) => Ok(0),
            Err(err) => Err(err.into()),
        }
    }

    /// The persisted next-sequence floor for `prefix`, *certified against the
    /// current index generation*: served from the in-memory prefix index when
    /// it was read at-or-after the listing the current generation stands for,
    /// otherwise re-read with one GET (per prefix, not per partition) and
    /// cached under that generation.
    ///
    /// Why this certifies the LATEST fast path: the floor is raised
    /// write-ahead of *every* segment delete (segments are deleted only through
    /// [`Self::retire_segments`], which raises this floor first), and
    /// `expire_prefix_segments` persists each
    /// affected sub-stream's tail into `watermark.high` *before* that raise.
    /// So `watermark.high` of a prefix-coalesced sub-stream can only advance
    /// in an operation that subsequently raises this floor. A floor value read
    /// after our latest listing therefore covers every watermark advance whose
    /// segment deletion that listing could have reflected — if the floor has
    /// not risen since a `watermark.json` read, that read is still the current
    /// high floor, and no per-partition conditional GET is needed.
    ///
    /// Generation-checked commit: the GET is issued after capturing the
    /// generation, and the result is cached only if no listing/prune committed
    /// meanwhile — a stale read can never be certified against a newer view.
    /// The un-cached value is still returned: it is valid for the caller's own
    /// (older-generation) segment snapshot, whose tails a newer prune can only
    /// have kept or removed, never advanced.
    pub(super) async fn certified_seq_floor(&self, prefix: &str) -> Result<u64> {
        // Lock-free fast path: a floor already certified for the current
        // generation is served from memory.
        if let Some(floor) = self.cached_certified_seq_floor(prefix)? {
            return Ok(floor);
        }

        // Single-flight the sync per prefix (same lock as the index refresh):
        // concurrent stale readers re-check under the lock and are served by
        // the winner's GET instead of issuing N duplicates.
        let sync = self.prefix_read_sync_lock(prefix)?;
        let _guard = sync.lock().await;

        if let Some(floor) = self.cached_certified_seq_floor(prefix)? {
            return Ok(floor);
        }

        let generation = self
            .prefixes
            .index()?
            .get(prefix)
            .map(|entry| entry.generation)
            .unwrap_or_default();

        let floor = self.read_seq_floor(prefix).await?;

        {
            let mut index = self.prefixes.index()?;
            let entry = index.entry(prefix.to_owned()).or_default();
            // A prune can bump the generation without taking the single-flight
            // lock, so commit only if no such loss happened during the GET — a
            // stale read must never be certified against a newer view. The
            // value is still returned: it is valid for the caller's own
            // segment snapshot.
            if entry.generation == generation {
                entry.seq_floor = Some((floor, generation));
            }
        }

        Ok(floor)
    }

    /// Forget any certified seq floor cached for `prefix`, so the next
    /// [`Self::certified_seq_floor`] re-reads it.
    ///
    /// Called by [`Self::raise_seq_floor`] the moment the persisted floor moves.
    pub(super) fn invalidate_certified_seq_floor(&self, prefix: &str) -> Result<()> {
        self.prefixes.index().map(|mut index| {
            if let Some(entry) = index.get_mut(prefix) {
                entry.seq_floor = None;
            }
        })
    }

    /// The certified seq floor for `prefix` iff one is cached for the current
    /// index generation (see [`Self::certified_seq_floor`]).
    pub(super) fn cached_certified_seq_floor(&self, prefix: &str) -> Result<Option<u64>> {
        let index = self.prefixes.index()?;
        Ok(index.get(prefix).and_then(|entry| {
            entry
                .seq_floor
                .and_then(|(floor, at)| (at == entry.generation).then_some(floor))
        }))
    }

    /// Raise the persisted next-sequence floor for `prefix` to at least `floor`
    /// (#77). MUST be called write-ahead of deleting any segment, so a freed
    /// sequence name is never reused — [`Self::retire_segments`] is the one
    /// delete path and does exactly that. Max-fold CAS: a lost race means another
    /// worker wrote concurrently — re-read and, if the value already covers our
    /// floor, we are done; otherwise retry. Returns an error on persistent
    /// contention so the caller aborts the delete rather than break the invariant.
    ///
    /// **Headroom (DEV-675).** When the floor has to move it is written as
    /// `headroom`, not `floor`, whenever that is higher. Returns the floor now
    /// persisted — the value read when no write was needed — so the caller knows
    /// every name below it may go without another write. `headroom` must not
    /// exceed the highest name ever created + 1: a floor up to there makes no
    /// writer skip a name, so #77 and the tail probe's contiguity (#112) are
    /// unchanged; only a floor *above* it would open a gap.
    pub(super) async fn raise_seq_floor(
        &self,
        prefix: &str,
        floor: u64,
        headroom: u64,
    ) -> Result<u64> {
        const MAX_ATTEMPTS: usize = 16;
        let location = self.seq_floor_location(prefix);
        let target = floor.max(headroom);

        for _ in 0..MAX_ATTEMPTS {
            let (current, version) = match self.object_store.get(&location).await {
                Ok(result) => {
                    let version = UpdateVersion {
                        e_tag: result.meta.e_tag.clone(),
                        version: result.meta.version.clone(),
                    };
                    let current =
                        serde_json::from_slice::<SeqFloor>(&result.bytes().await?)?.next_seq_floor;
                    (current, Some(version))
                }
                Err(object_store::Error::NotFound { .. }) => (0, None),
                Err(err) => return Err(err.into()),
            };

            if current >= floor {
                return Ok(current);
            }

            let payload = PutPayload::from(Bytes::from(serde_json::to_vec(&SeqFloor {
                next_seq_floor: target,
            })?));
            let mode = match &version {
                Some(version) => PutMode::Update(version.clone()),
                None => PutMode::Create,
            };

            match self
                .object_store
                .put_opts(
                    &location,
                    payload,
                    PutOptions {
                        mode,
                        ..Default::default()
                    },
                )
                .await
            {
                Ok(_) => {
                    // The persisted floor moved, so any floor this process has
                    // certified is now stale. Drop it here rather than relying on
                    // the caller's later `index_prune` to bump the generation.
                    //
                    // Every raise call site does prune afterwards, but *afterwards*
                    // is the problem: between this PUT and that bump the generation
                    // is unchanged, so a concurrent `certified_seq_floor` would be
                    // served the pre-raise value. That is harmless for the LATEST
                    // fast path, which only compares watermarks, and not harmless
                    // for `tail_next_seq_folded` (#278), which picks the next
                    // sequence *name* from it — serving a floor from before the
                    // raise is how a just-freed name gets reused, the one thing #77
                    // forbids. Invalidating at the source closes the window without
                    // making anything depend on raise-then-prune ordering.
                    self.invalidate_certified_seq_floor(prefix)?;
                    return Ok(target);
                }
                // Lost the CAS (create race or stale version) — re-read and retry.
                Err(object_store::Error::AlreadyExists { .. })
                | Err(object_store::Error::Precondition { .. }) => continue,
                Err(err) => return Err(err.into()),
            }
        }

        error!(prefix, floor, "seq floor CAS exhausted retries");
        // Retriable: contention exhaustion, not a permanent fault (#6/#129).
        Err(Error::Api(ErrorCode::KafkaStorageError))
    }

    /// The durable era-epoch object for `prefix` (#92).
    pub(super) fn era_location(&self, prefix: &str) -> Path {
        Path::from(format!(
            "clusters/{}/prefixes/{}/era.json",
            self.identity.cluster, prefix,
        ))
    }

    /// The lease epoch currently recorded in `prefix`'s `lease.json` (#59); `0`
    /// when no lease object exists. Read-only — does not acquire or renew.
    pub(super) async fn read_lease_epoch(&self, prefix: &str) -> Result<i64> {
        match self.object_store.get(&self.lease_location(prefix)).await {
            Ok(result) => Ok(serde_json::from_slice::<PrefixLease>(&result.bytes().await?)?.epoch),
            Err(object_store::Error::NotFound { .. }) => Ok(0),
            Err(err) => Err(err.into()),
        }
    }

    /// The highest `writer_epoch` across `prefix`'s currently-cached segment
    /// footers; `0` when none are known. The leaseless flush force-refreshes the
    /// index (fold-before-claim) immediately before seeding, so at seed time this
    /// reflects every live pre-cutover segment.
    pub(super) fn max_footer_epoch(&self, prefix: &str) -> Result<i64> {
        Ok(self
            .prefixes
            .index()?
            .get(prefix)
            .map(|index| {
                index
                    .segments
                    .values()
                    .map(|cached| cached.footer.writer_epoch)
                    .max()
                    .unwrap_or(0)
            })
            .unwrap_or(0))
    }

    /// The leaseless era epoch for `prefix` (#92), seeding it on first use. The
    /// era is `max(lease epoch, max footer epoch) + 1` (never 0), so a leaseless
    /// segment strictly out-epochs every pre-cutover lease-era segment and a
    /// straggler can never win the overlap tie-break. Create-only and cached: the
    /// first writer to seed wins, and any peer racing the same prefix reads and
    /// adopts that value — so all replicas converge on one constant era. Called
    /// on the leaseless flush path *after* the forced index refresh, so
    /// `max_footer_epoch` sees every folded segment.
    pub(super) async fn seed_era_epoch(&self, prefix: &str) -> Result<i64> {
        if let Some(era) = self.prefixes.era(prefix)? {
            return Ok(era);
        }

        let location = self.era_location(prefix);

        // Already seeded durably (this process is cold, or a peer seeded first)?
        match self.object_store.get(&location).await {
            Ok(result) => {
                let era = serde_json::from_slice::<Era>(&result.bytes().await?)?.era_epoch;
                self.cache_era(prefix, era)?;
                return Ok(era);
            }
            Err(object_store::Error::NotFound { .. }) => {}
            Err(err) => return Err(err.into()),
        }

        let floor = self
            .read_lease_epoch(prefix)
            .await?
            .max(self.max_footer_epoch(prefix)?);
        let era = floor + 1;
        let payload = PutPayload::from(Bytes::from(serde_json::to_vec(&Era { era_epoch: era })?));

        match self
            .object_store
            .put_opts(
                &location,
                payload,
                PutOptions {
                    mode: PutMode::Create,
                    ..Default::default()
                },
            )
            .await
        {
            Ok(_) => {
                self.cache_era(prefix, era)?;
                debug!(prefix, era, "leaseless era seeded");
                Ok(era)
            }
            // A peer seeded concurrently — adopt the durable value, not ours.
            Err(object_store::Error::AlreadyExists { .. }) => {
                let result = self.object_store.get(&location).await?;
                let era = serde_json::from_slice::<Era>(&result.bytes().await?)?.era_epoch;
                self.cache_era(prefix, era)?;
                Ok(era)
            }
            Err(err) => Err(err.into()),
        }
    }

    /// Cache a resolved era epoch (monotonic, like the other hints — the durable
    /// object is immutable, so the value can only ever be the same one).
    pub(super) fn cache_era(&self, prefix: &str, era: i64) -> Result<()> {
        self.prefixes.cache_era(prefix, era)
    }

    /// Roll `prefix` back to the lease regime (#92): rewrite `lease.json` with an
    /// epoch strictly above the seeded era, so a restarted old lease-holder — on
    /// its next acquire (which bumps `epoch + 1`) — stamps segments that
    /// out-epoch every leaseless-era segment and wins the overlap tie-break. Run
    /// per active prefix during the *reverse* quiesce-and-flip, after the
    /// leaseless fleet has drained and before old pods restart. Returns the lease
    /// epoch written.
    ///
    /// The write is a plain CAS against the current lease version (or a create),
    /// with an already-expired term so the first old pod re-acquires immediately.
    ///
    /// Operationally invoked (see `docs/migration-scos.md`); no in-tree caller
    /// until a migration CLI subcommand wires it, so allow it to stand unused.
    #[allow(dead_code)]
    pub(super) async fn rollback_prefix_to_lease(&self, prefix: &str) -> Result<i64> {
        let era = self.seed_era_epoch(prefix).await?;
        let epoch = era + 1;
        let location = self.lease_location(prefix);

        let version = match self.object_store.get(&location).await {
            Ok(result) => Some(UpdateVersion {
                e_tag: result.meta.e_tag.clone(),
                version: result.meta.version.clone(),
            }),
            Err(object_store::Error::NotFound { .. }) => None,
            Err(err) => return Err(err.into()),
        };

        let lease = PrefixLease {
            epoch,
            holder: format!("{}-rollback", self.identity.writer_id),
            // Expired on purpose: the first restarted lease pod re-acquires at
            // once (bumping to `epoch + 1`), rather than waiting out a term.
            expires_at_ms: 0,
            maintained_at_ms: 0,
        };
        let payload = PutPayload::from(Bytes::from(serde_json::to_vec(&lease)?));
        let mode = match &version {
            Some(version) => PutMode::Update(version.clone()),
            None => PutMode::Create,
        };

        _ = self
            .object_store
            .put_opts(
                &location,
                payload,
                PutOptions {
                    mode,
                    ..Default::default()
                },
            )
            .await?;
        debug!(prefix, epoch, era, "prefix rolled back to lease regime");
        Ok(epoch)
    }

    /// The next free segment sequence for `prefix`, read from the tail of the
    /// `segments/` listing (#57). Zero-padded names sort lexicographically by
    /// sequence, so the greatest listed name is the tail. Used to seed the hint
    /// cold and to resync after a `Create` conflict.
    pub(super) async fn tail_next_seq(&self, prefix: &str) -> Result<u64> {
        let listing = self.segment_prefix(prefix);
        let mut list_stream = self.scan(Scan::SegmentIndex, &listing);
        let mut max: Option<u64> = None;

        while let Some(meta) = list_stream
            .next()
            .await
            .transpose()
            .inspect_err(|err| error!(?err, prefix))?
        {
            let Some(name) = meta.location.parts().next_back() else {
                continue;
            };

            let name = name.as_ref();
            if name.len() < 20 {
                continue;
            }

            let Ok(seq) = u64::from_str(&name[0..20]) else {
                continue;
            };

            max = Some(max.map_or(seq, |m| m.max(seq)));
        }

        // Fold in the persisted floor (#77): a sequence name freed by
        // retention/compaction must never be reused, even when the surviving
        // listing's max has dropped below it (or the prefix listed empty).
        let floor = self.read_seq_floor(prefix).await?;
        Ok(max.map_or(0, |m| m + 1).max(floor))
    }

    /// The name after the last one taken beyond `taken`, which a lost create
    /// proved occupied (DEV-692): a listing that starts after it, so it costs
    /// what was created since rather than the whole prefix.
    pub(super) async fn next_after_taken(&self, prefix: &str, taken: u64) -> Result<u64> {
        let mut listing = self.scan_from(
            Scan::SegmentIndex,
            &self.segment_prefix(prefix),
            &self.segment_location(prefix, taken),
        );

        let mut next = taken + 1;

        while let Some(meta) = listing
            .next()
            .await
            .transpose()
            .inspect_err(|err| error!(?err, prefix, taken))?
        {
            if let Some(seq) = Self::segment_seq_of(&meta.location) {
                next = next.max(seq + 1);
            }
        }

        Ok(next)
    }

    /// The next free segment sequence for `prefix`, derived from the *already
    /// force-folded* in-memory index instead of a fresh LIST (#91). The leaseless
    /// flush (`fold-before-claim`) calls [`Self::refresh_prefix_index_forced`]
    /// immediately before this, so the cached segment set already reflects every
    /// live sequence — including a peer replica's seconds-old create. The full
    /// `tail_next_seq` LIST per conflict attempt was therefore redundant: it
    /// re-read what the forced refresh had just listed. Still folds the persisted
    /// seq floor (#77) so a name freed by retention/compaction is never reused.
    ///
    /// Derived from every sequence the listing *resolved* — decoded segments and
    /// undecodable objects alike ([`PrefixIndex::resolved_max`]) — because a
    /// candidate must be free in the **namespace**, not merely absent from the
    /// readable set: an occupied-but-undecodable name would otherwise be re-picked
    /// on every attempt and burn the whole create-CAS budget (#157). This matches
    /// the name-derived [`Self::tail_next_seq`] the leased/compaction path uses.
    /// Takes the floor through [`Self::certified_seq_floor`] rather than a second
    /// live GET, which is what made the steady-state flush read
    /// `seq-floor.json` twice milliseconds apart (#278).
    ///
    /// **Why one read still establishes #77.** The invariant is that a sequence
    /// name freed by retention or compaction is never reused, and it needs a
    /// floor observed *after* the tail. That ordering is preserved, in both
    /// cases and for different reasons:
    ///
    /// - **Probe resolved the tail.** There is exactly one path returning
    ///   [`TailProbe::Resolved`], and it is inside the branch that observed the
    ///   tail *absent* — which reads the floor live via
    ///   [`Self::probe_seq_floor`] and certifies it under the current
    ///   generation. So a cache hit here can only be that read: fresh, and
    ///   ordered after the absence it followed. Never an older caller's value,
    ///   because the probe overwrites it on the way out.
    /// - **Probe was inconclusive.** The forced refresh falls through to the
    ///   authoritative LIST, which bumps the generation. The cached floor is
    ///   then certified against a superseded view, so
    ///   [`Self::certified_seq_floor`] declines it and re-reads — the fallback,
    ///   taken because the generation moved rather than because anything assumed
    ///   it had not.
    ///
    /// A prune by this process also bumps the generation, and a floor raise by
    /// another replica is exactly what the live read on the inconclusive path
    /// catches. So the removed GET was redundant, not load-bearing: it could
    /// only ever re-read what the probe had just read under the same generation.
    pub(super) async fn tail_next_seq_folded(&self, prefix: &str) -> Result<u64> {
        let listed_max = self
            .prefixes
            .index()?
            .get(prefix)
            .and_then(PrefixIndex::resolved_max);
        let floor = self.certified_seq_floor(prefix).await?;
        Ok(listed_max.map_or(0, |m| m + 1).max(floor))
    }

    /// Resolve a create-only segment PUT at `candidate`, disambiguating an
    /// *ambiguous* result through the per-segment footer nonce (#89).
    ///
    /// `AlreadyExists` is unambiguous: a peer won the sequence. Any other error
    /// is ambiguous — the create may have landed durably before the response was
    /// lost — so the footer at `candidate` is probed and the object adopted iff
    /// it carries our nonce. Our nonce can only exist at a sequence our own PUT
    /// won, so a match is proof the create succeeded; blind-retrying at the next
    /// sequence would double-write the payload. A *peer's* footer means we lost
    /// the sequence exactly as in the `AlreadyExists` case and the transport
    /// error was moot. No footer at all means the create genuinely did not land
    /// (the store is read-after-write consistent, so a durable create would be
    /// visible) and a probe that itself errors leaves it unknown — both surface
    /// the storage error for a retry, which log-based dedup (#88) makes safe.
    ///
    /// One definition for the leaseless flush and for compaction (#286).
    /// Compaction used to treat every ambiguous PUT as a plain error, so a
    /// merged segment that had actually landed was retried as a failure and its
    /// whole payload re-uploaded — the #130 write amplification.
    pub(super) async fn resolve_segment_create<T: Debug>(
        &self,
        prefix: &str,
        candidate: u64,
        nonce: u64,
        result: Result<T, object_store::Error>,
    ) -> SegmentCreate {
        let error = match result {
            Ok(outcome) => {
                debug!(?outcome, prefix, candidate);
                return SegmentCreate::Won;
            }

            Err(object_store::Error::AlreadyExists { .. }) => {
                debug!(prefix, candidate, "segment seq taken, re-deriving");
                return SegmentCreate::Lost { ambiguous: false };
            }

            Err(error) => error,
        };

        match self
            .read_segment_footer(&self.segment_location(prefix, candidate))
            .await
        {
            Ok(Some(found)) if found.nonce == nonce => {
                debug!(prefix, candidate, "ambiguous PUT adopted via nonce");
                SegmentCreate::Won
            }

            Ok(Some(_)) => {
                debug!(prefix, candidate, ?error, "ambiguous PUT lost to peer");
                SegmentCreate::Lost { ambiguous: true }
            }

            Ok(None) => {
                debug!(
                    prefix,
                    candidate,
                    ?error,
                    "ambiguous PUT did not land, failing retriably"
                );
                SegmentCreate::Failed(error.into())
            }

            Err(probe_error) => {
                // A 404 here is the probe's answer, not a fault: the create did
                // not land, which is exactly what this read asks (#408). Counted
                // as its own caller so it is not mistaken for a stale index
                // entry — it scales with ambiguous PUTs, and no reconciliation
                // reduces it.
                if let Error::ObjectStore(ref inner) = probe_error
                    && matches!(**inner, object_store::Error::NotFound { .. })
                {
                    SEGMENT_ABSENT.add(1, &[KeyValue::new("caller", "create_probe")]);
                }

                debug!(
                    prefix,
                    candidate,
                    ?error,
                    ?probe_error,
                    "ambiguous PUT unresolved"
                );
                SegmentCreate::Failed(error.into())
            }
        }
    }

    /// Write `payload` — encoded with `nonce` in its footer — as the next
    /// create-only segment under `prefix`, and return its assigned sequence
    /// (#57). The create is the authority: on a lost sequence, fold and retry
    /// the next free one. There is no lease to re-validate since #177 — the
    /// leaseless arbiter (#86) makes the create-only CAS itself the arbiter, so
    /// a loser is never a fenced writer, only a slower one. The ambiguous PUT
    /// is resolved as the leaseless flush resolves it (#286), through
    /// [`Self::resolve_segment_create`].
    ///
    /// **Staged, then copied (DEV-662).** A create-only PUT is decided when its
    /// body has finished uploading, so the payload is uploaded once to
    /// [`Self::staging_location`], where nothing contends, and the merged
    /// segment is a server-side create-only copy of it: a lost attempt
    /// re-uploads nothing. A store without a create-only copy falls back to the
    /// direct upload once and for good.
    ///
    /// **Claimed, then created (DEV-662).** Staging was not enough on the real
    /// bucket: a prefix took a producer segment every ~80 ms, one attempt —
    /// re-reading the tail, then the copy — took ~230 ms, and every attempt of
    /// every pass found its name taken. So the compactor first wins a
    /// [`Self::claim_tail`], an empty segment as cheap to create as a
    /// producer's, and only then creates the merged segment at the name right
    /// behind it. Producers that fold the claim wait for that segment
    /// ([`Self::yield_to_compaction_claim`]) rather than take its name, so the
    /// merged create no longer needs the tail to hold still for a round trip.
    ///
    /// Everything readers see is unchanged but for the empty claim: the merged
    /// object is created create-only at the tail of `segments/` with the same
    /// bytes, footer and nonce as before, so seq order, the single listing, the
    /// overlap tie-break and the ambiguous-create adoption (#89, #401) all hold.
    pub(super) async fn assign_and_create_segment(
        &self,
        prefix: &str,
        payload: PutPayload,
        nonce: u64,
        role: SegmentCreateRole,
    ) -> Result<u64> {
        let mut staged = self.stage_segment(prefix, &payload, nonce).await?;

        let created = self
            .claim_segment_sequence(prefix, &payload, &mut staged, nonce, role)
            .await;

        if let Some(staged) = staged {
            self.discard_staged(&staged).await;
        }

        created
    }

    /// Upload `payload` to its staging object, or `None` when this store has
    /// shown it cannot copy create-only.
    async fn stage_segment(
        &self,
        prefix: &str,
        payload: &PutPayload,
        nonce: u64,
    ) -> Result<Option<Path>> {
        if self
            .staged_create_unsupported
            .load(atomic::Ordering::Relaxed)
        {
            return Ok(None);
        }

        let location = self.staging_location(prefix, nonce);

        _ = self
            .object_store
            .put_opts(&location, payload.clone(), PutOptions::default())
            .await?;

        Ok(Some(location))
    }

    /// Delete a staging object, logging rather than failing: the merged segment
    /// is already decided either way, and [`Self::sweep_staged`] collects what
    /// this misses.
    async fn discard_staged(&self, staged: &Path) {
        if let Err(error) = self.object_store.delete(staged).await {
            warn!(?error, %staged, "discarding a staged segment");
        }
    }

    /// Delete staging objects under `prefix` that outlived any merge that could
    /// still be copying them (DEV-662): a compactor that crashed, or whose pass
    /// was cancelled, between staging a payload and discarding it.
    ///
    /// An hour is far above a merge's whole conflict loop, so the sweep cannot
    /// pull a payload from under a live copy — the copy would fail and the merge
    /// retry on the next pass, which is the cost of being wrong, not a lost
    /// write. One LIST per drained prefix per maintenance tick, off the read
    /// path.
    pub(super) async fn sweep_staged(&self, prefix: &str) {
        const ORPHANED_AFTER: Duration = Duration::from_secs(60 * 60);

        let Some(cutoff) = SystemTime::now()
            .checked_sub(ORPHANED_AFTER)
            .and_then(|cutoff| cutoff.duration_since(SystemTime::UNIX_EPOCH).ok())
            .and_then(|cutoff| i64::try_from(cutoff.as_millis()).ok())
        else {
            return;
        };

        let orphans = match self
            .object_store
            .list(Some(&self.staging_prefix(prefix)))
            .try_filter(|meta| std::future::ready(meta.last_modified.timestamp_millis() < cutoff))
            .map_ok(|meta| meta.location)
            .try_collect::<Vec<_>>()
            .await
        {
            Ok(orphans) => orphans,
            Err(error) => {
                warn!(?error, prefix, "listing staged segments");
                return;
            }
        };

        for orphan in orphans {
            debug!(prefix, %orphan, "sweeping an orphaned staged segment");
            self.discard_staged(&orphan).await;
        }
    }

    /// One create-only attempt at `location`: a copy of `staged` when there is
    /// one, the direct upload of `payload` otherwise. Returns whether the
    /// payload went over the wire, which is what a lost attempt costs (#130).
    async fn create_segment_at(
        &self,
        location: &Path,
        payload: &PutPayload,
        staged: &mut Option<Path>,
    ) -> (Result<(), object_store::Error>, bool) {
        if let Some(from) = staged.as_ref() {
            match self
                .object_store
                .copy_opts(
                    from,
                    location,
                    CopyOptions {
                        mode: CopyMode::Create,
                        ..Default::default()
                    },
                )
                .await
            {
                Err(object_store::Error::NotSupported { source }) => {
                    warn!(
                        %source,
                        "no create-only copy on this store: merged segments upload at the tail"
                    );
                    self.staged_create_unsupported
                        .store(true, atomic::Ordering::Relaxed);

                    if let Some(from) = staged.take() {
                        self.discard_staged(&from).await;
                    }
                }

                copied => return (copied, false),
            }
        }

        let uploaded = self
            .object_store
            .put_opts(
                location,
                payload.clone(),
                PutOptions {
                    mode: PutMode::Create,
                    attributes: Attributes::new(),
                    ..Default::default()
                },
            )
            .await
            .map(|_| ());

        (uploaded, true)
    }

    /// The conflict loop of [`Self::assign_and_create_segment`]: win a claim at
    /// the tail, then create the merged segment right behind it.
    async fn claim_segment_sequence(
        &self,
        prefix: &str,
        payload: &PutPayload,
        staged: &mut Option<Path>,
        nonce: u64,
        role: SegmentCreateRole,
    ) -> Result<u64> {
        /// Bounds the merged creates behind won claims; far above any real
        /// contention, since producers yield those names.
        const MAX_ATTEMPTS: usize = 64;

        /// Bounds the claim rounds lost to producers (DEV-662). A claim round
        /// is one PUT of a few dozen bytes, so the budget is sized in time:
        /// ~13 s at the bucket's ~50 ms, against the 64 rounds a hot prefix
        /// outlasted there.
        const MAX_CLAIM_ROUNDS: u64 = 256;

        let attributes = [KeyValue::new("role", role.as_str())];
        let payload_len = payload.content_length() as u64;

        // Conflict accounting for the exhaustion terminal and for #130: how often
        // the claim loses the tail to a producer, how often a producer took the
        // name behind a won claim anyway, and how many payload bytes that cost.
        let (mut claim_conflicts, mut conflicts, mut rewritten) = (0u64, 0u64, 0u64);

        // #77's invariant is that a sequence name freed by retention or
        // compaction is never reused, and it needs a floor observed *after* the
        // tail. The hint cannot supply one. `set_seq` only ever rises within
        // *this* process, and nothing else touches `segment_seqs` — so a peer's
        // `retire_segments`, which raises the durable floor write-ahead of the
        // delete and frees every name below it, is invisible here. A create at
        // such a name then **succeeds**: the create-only CAS proves the name is
        // unoccupied, which is not the same as fresh. Every replica still
        // caching the retired segment's footer under that name then serves it
        // against the reborn object — which is #432, and #77's own comment
        // predicted it verbatim.
        //
        // Read the floor live rather than through `certified_seq_floor`. That
        // cache is keyed on the index generation, and `index_insert` — the
        // writer fast path every create takes — does not bump it, so a peer's
        // raise can stay uncertified for as long as this process neither lists
        // nor prunes. A floor that is merely *usually* fresh does not establish
        // an invariant whose failure is a wrong offset.
        //
        // One GET per compaction create is what that costs, and this is not the
        // produce path: the leaseless flush derives every candidate from
        // `tail_next_seq_folded`, which has folded the floor all along. #116's
        // saving lives there and is untouched.
        //
        // The index the pass just refreshed is folded in too (DEV-662): the
        // hint is this process's last create, a whole merge behind producers.
        let mut candidate = match self.cached_seq(prefix)? {
            Some(seq) => {
                let listed = self
                    .prefixes
                    .index()?
                    .get(prefix)
                    .and_then(PrefixIndex::resolved_max)
                    .map_or(0, |max| max + 1);

                seq.max(listed).max(self.read_seq_floor(prefix).await?)
            }

            // Already folded: `tail_next_seq` reads the floor live, after its
            // listing.
            None => self.tail_next_seq(prefix).await?,
        };

        let mut attempt = 0;

        while attempt < MAX_ATTEMPTS && claim_conflicts < MAX_CLAIM_ROUNDS {
            // A lost claim proves `candidate` is held, so the next round claims
            // the name after the last one created since, read by a listing
            // that starts at `candidate` — no backoff, no footer fold, and the
            // compaction lease means there is no herd to de-synchronise (#764).
            //
            // Climbing one name per lost round assumed a round is shorter than
            // the gap between two producer creates. On the DEV-692 bucket run
            // it was not: ~93 ms a round against a name every ~83 ms, behind a
            // forced refresh of 3.6 s that had left the claim ~40 names back.
            // Every claim that lost its first round lost all 256, merges fell
            // from 1 500 to 320 per 10 min, and one prefix grew to 16 912
            // segments. A jump to the real tail leaves only the race for the
            // next name, which a round wins as often as no producer creates
            // during it.
            let Some(claim) = self.claim_tail(prefix, candidate).await? else {
                claim_conflicts += 1;

                debug!(
                    candidate,
                    round = claim_conflicts,
                    prefix,
                    "compaction claim lost"
                );

                candidate = self
                    .next_after_taken(prefix, candidate)
                    .await?
                    .max(self.tail_next_seq_folded(prefix).await?);
                continue;
            };

            attempt += 1;
            let won = claim.seq + 1;

            let (put_result, uploaded) = self
                .create_segment_at(&self.segment_location(prefix, won), payload, staged)
                .await;

            let outcome = self
                .resolve_segment_create(prefix, won, nonce, put_result)
                .await;

            // Folded and indexed only now, after the copy, so nothing delays it:
            // `fold_below_won` may list, and producers are yielding meanwhile.
            self.fold_below_won(prefix, claim.seq).await;
            self.index_insert(prefix, claim.seq, claim.footer, Self::now_ms())?;

            match outcome {
                SegmentCreate::Won => {
                    SEGMENT_CREATES.add(1, &attributes);
                    self.set_seq(prefix, won + 1)?;
                    debug!(
                        prefix,
                        claim = claim.seq,
                        won,
                        attempt,
                        "merged segment landed"
                    );
                    return Ok(won);
                }

                SegmentCreate::Lost { .. } => {
                    // A producer that did not yield: one older than DEV-662, or
                    // one whose yield budget had run out.
                    conflicts += 1;
                    SEGMENT_CREATE_CONFLICTS.add(1, &attributes);
                    if uploaded {
                        rewritten += payload_len;
                        SEGMENT_CREATE_BYTES_REWRITTEN.add(payload_len, &attributes);
                    }

                    debug!(won, attempt, prefix, "claimed successor taken, reclaiming");

                    if !self.fold_segment_footer(prefix, won).await {
                        self.refresh_prefix_index_forced(prefix).await?;
                    }
                    candidate = self.tail_next_seq_folded(prefix).await?;
                }

                SegmentCreate::Failed(error) => return Err(error),
            }
        }

        error!(
            prefix,
            candidate,
            role = role.as_str(),
            claim_conflicts,
            conflicts,
            payload_len,
            bytes_rewritten = rewritten,
            "segment sequence assignment exhausted retries"
        );
        // Retriable: contention exhaustion, not a permanent fault (#6/#129).
        Err(Error::Api(ErrorCode::KafkaStorageError))
    }

    /// Create a compaction claim at `candidate` (DEV-662): a segment with no
    /// entries, stamped [`Self::COMPACTION_CLAIM_EPOCH`]. `None` when a producer
    /// holds the name.
    ///
    /// The claim is what lets a merged segment win a tail that moves faster
    /// than one compaction attempt. It is a few dozen bytes, so it races
    /// producers on the same terms they race each other; and once it is the
    /// tail, a producer that folds it waits for the segment behind it
    /// ([`Self::yield_to_compaction_claim`]) instead of taking that name.
    ///
    /// Nothing about names changes: the claim and the merged segment are both
    /// created create-only at the tail, the merged one at a name whose
    /// predecessor exists, so the contiguity the tail probe proves from (#112)
    /// holds, the incremental cursor misses nothing, and a freed name is still
    /// never reused (#77). For a reader the claim is an empty segment — no
    /// sub-stream, so no offsets — that the next merge retires like any other.
    /// Its own nonce makes an ambiguous create adoptable as any segment's is
    /// (#89, #401).
    async fn claim_tail(&self, prefix: &str, candidate: u64) -> Result<Option<CompactionClaim>> {
        let attributes = [KeyValue::new(
            "role",
            SegmentCreateRole::CompactionClaim.as_str(),
        )];

        let nonce = rng().random::<u64>();
        let (payload, footer) = self.encode_segment_indexed(
            &[],
            Self::COMPACTION_CLAIM_EPOCH,
            nonce,
            self.tuning.segment_format_version,
        )?;

        let result = self
            .object_store
            .put_opts(
                &self.segment_location(prefix, candidate),
                payload,
                PutOptions {
                    mode: PutMode::Create,
                    attributes: Attributes::new(),
                    ..Default::default()
                },
            )
            .await;

        match self
            .resolve_segment_create(prefix, candidate, nonce, result)
            .await
        {
            SegmentCreate::Won => {
                SEGMENT_CREATES.add(1, &attributes);
                self.set_seq(prefix, candidate + 1)?;
                Ok(Some(CompactionClaim {
                    seq: candidate,
                    footer,
                }))
            }

            SegmentCreate::Lost { .. } => {
                SEGMENT_CREATE_CONFLICTS.add(1, &attributes);
                Ok(None)
            }

            SegmentCreate::Failed(error) => Err(error),
        }
    }

    /// The claim a segment from [`Self::assign_and_create_segment`] was created
    /// behind (DEV-662): always the name right below it, which is what lets the
    /// per-key pass retire its claims with the segments it rewrote.
    pub(super) fn claim_of(created: u64) -> u64 {
        created.saturating_sub(1)
    }

    /// Whether `footer` is a compaction claim (DEV-662).
    pub(super) fn is_compaction_claim(footer: &SegmentFooter) -> bool {
        footer.entries.is_empty() && footer.writer_epoch == Self::COMPACTION_CLAIM_EPOCH
    }

    /// Whether the segment just below `candidate` is a compaction claim still
    /// waiting for its merged segment (DEV-662), as this process's index has it.
    ///
    /// Aged by the claim's append time as the store reports it, so a claim
    /// whose compactor died is ignored once [`Self::COMPACTION_CLAIM_TTL`] has
    /// passed for every replica; the caller's own budget bounds what clock skew
    /// can add to that.
    fn compaction_claim_below(&self, prefix: &str, candidate: u64) -> Result<bool> {
        let Some(below) = candidate.checked_sub(1) else {
            return Ok(false);
        };

        let index = self.prefixes.index()?;

        Ok(index
            .get(prefix)
            .and_then(|entry| entry.segments.get(&below))
            .is_some_and(|cached| {
                Self::is_compaction_claim(&cached.footer)
                    && Self::now_ms().saturating_sub(cached.last_modified_ms)
                        < Self::COMPACTION_CLAIM_TTL.as_millis() as i64
            }))
    }

    /// Hold a leaseless flush off the name behind a compaction claim until the
    /// merged segment lands there (DEV-662), returning the candidate to claim.
    ///
    /// Without this a merged segment never lands under sustained produce: on
    /// the DEV-662 GCS run a prefix took a producer segment every ~80 ms and a
    /// compaction attempt took ~230 ms, and all 64 attempts of every pass lost.
    /// The claim is decided by a request as small as a producer's, and this is
    /// what makes winning it enough.
    ///
    /// The wait is a hint, never part of the arbiter: the create-only CAS still
    /// decides every name, so a producer that does not wait — a binary older
    /// than DEV-662, one past its budget, one that never folded the claim —
    /// costs the compactor a reclaim and nothing else. `yielded` is the flush's
    /// running total, bounded by [`Self::COMPACTION_CLAIM_TTL`] whatever the
    /// claims and the clocks say.
    pub(super) async fn yield_to_compaction_claim(
        &self,
        prefix: &str,
        mut candidate: u64,
        yielded: &mut Duration,
    ) -> Result<u64> {
        if !self.compaction_claim_below(prefix, candidate)? {
            return Ok(candidate);
        }

        let outcome = loop {
            if *yielded >= Self::COMPACTION_CLAIM_TTL {
                break "expired";
            }

            sleep(Self::COMPACTION_CLAIM_POLL).await;
            *yielded += Self::COMPACTION_CLAIM_POLL;

            self.refresh_prefix_index_forced(prefix).await?;
            candidate = self.tail_next_seq_folded(prefix).await?;

            if !self.compaction_claim_below(prefix, candidate)? {
                break "released";
            }
        };

        FLUSH_COMPACTION_YIELDS.add(1, &[KeyValue::new("outcome", outcome)]);
        debug!(
            prefix,
            candidate,
            ?yielded,
            outcome,
            "yielded to a compaction claim"
        );

        Ok(candidate)
    }

    /// Fold every segment between the index cursor and `won` into the prefix
    /// index, before the caller's `index_insert` moves the cursor to `won`
    /// (#616).
    ///
    /// The first candidate in [`Self::assign_and_create_segment`] comes from
    /// the process's own hint or a name-only [`Self::tail_next_seq`], never
    /// from the index, so a create can win a name above segments a broker made
    /// after the index was last refreshed. Both the incremental listing and
    /// the tail probe start at [`PrefixIndex::resolved_max`], so once the
    /// merged segment is inserted those segments are invisible until the
    /// whole-prefix reconcile — and run selection, expiry and coverage spend
    /// that window on a view with holes in it.
    ///
    /// A forced refresh rather than a footer GET per skipped sequence: it is
    /// the same fold the leaseless flush does before it claims (#91), it lists
    /// incrementally from the cursor so it costs O(skipped), and it resolves
    /// what a per-sequence fold cannot — names freed under a raised floor and
    /// undecodable objects. It runs only when the won name is *not* the
    /// cursor's successor, which is every create whose candidate the index
    /// already accounts for, so the steady state pays nothing.
    ///
    /// A failed refresh is logged, not returned: the segment is already
    /// durable, and failing here would leave it unindexed and its run
    /// unretired. The hole it leaves is the one the reconcile closed before.
    async fn fold_below_won(&self, prefix: &str, won: u64) {
        let cursor = match self.prefixes.index() {
            Ok(index) => index.get(prefix).and_then(PrefixIndex::resolved_max),
            Err(error) => {
                warn!(?error, prefix, won, "reading the index cursor");
                return;
            }
        };

        if cursor.is_some_and(|cursor| cursor + 1 >= won) {
            return;
        }

        if let Err(error) = self.refresh_prefix_index_forced(prefix).await {
            warn!(?error, prefix, won, ?cursor, "folding below a won segment");
        }
    }

    /// Read a segment's self-describing footer (#58/#64) with at most two ranged
    /// GETs of the object tail — never the record body: one `Suffix` GET of the
    /// fixed trailer to learn the footer length, then one `Suffix` GET of the
    /// footer + trailer. Returns `None` if the object carries no trailer (a
    /// legacy #50 object). This is the read primitive the fetch path (#60) also
    /// builds on.
    pub(super) async fn read_segment_footer(
        &self,
        location: &Path,
    ) -> Result<Option<SegmentFooter>> {
        // One speculative suffix GET covers the trailer and, for almost every
        // segment, the whole footer too (#112 follow-up) — halving the per-footer
        // GETs the read/refresh path pays on non-writer replicas. `decode_segment_footer`
        // reads the trailer from the end of the buffer and slices the footer just
        // before it, so leading record bytes in the over-read are ignored.
        let over_read = SEGMENT_FOOTER_OVER_READ.max(SEGMENT_TRAILER_LEN);
        let buffer = self
            .object_store
            .get_opts(
                location,
                GetOptions {
                    range: Some(GetRange::Suffix(over_read as u64)),
                    ..Default::default()
                },
            )
            .await?
            .bytes()
            .await?;

        if buffer.len() < SEGMENT_TRAILER_LEN {
            return Ok(None);
        }

        let trailer = &buffer[buffer.len() - SEGMENT_TRAILER_LEN..];
        let magic = u32::from_be_bytes(trailer[14..18].try_into()?);
        if magic != SEGMENT_MAGIC {
            return Ok(None);
        }

        let footer_len = u64::from_be_bytes(trailer[0..8].try_into()?) as usize;

        // Fast path: the over-read already holds the whole `[footer || trailer]`.
        if SEGMENT_TRAILER_LEN + footer_len <= buffer.len() {
            return Self::decode_segment_footer(&buffer);
        }

        // Rare: a footer larger than the over-read (a prefix with very many
        // sub-streams). Fetch exactly the `[footer || trailer]` suffix.
        let tail = self
            .object_store
            .get_opts(
                location,
                GetOptions {
                    range: Some(GetRange::Suffix((SEGMENT_TRAILER_LEN + footer_len) as u64)),
                    ..Default::default()
                },
            )
            .await?
            .bytes()
            .await?;

        Self::decode_segment_footer(&tail)
    }

    /// The seq floor for the tail proof (#112), **always read fresh** — the one
    /// place the certified cache ([`Self::certified_seq_floor`]) must not be used.
    /// A peer can raise the durable floor without bumping our index generation, so
    /// a certified value can be stale-low; everywhere else that only *understates*
    /// a watermark (delaying visibility, never corrupting), but here it would make
    /// `floor <= seq` hold when it does not, which is precisely the direction that
    /// would let the probe miss a segment created at a raised floor. The proof
    /// needs a floor read ordered *after* the observed absence, and only a live GET
    /// gives that.
    ///
    /// The fresh value is certified under the current generation on the way out, so
    /// the read also serves the LATEST fast path rather than being pure overhead.
    /// Inlined rather than calling `certified_seq_floor` because the probe already
    /// holds the per-prefix single-flight lock that method takes.
    pub(super) async fn probe_seq_floor(&self, prefix: &str) -> Result<u64> {
        let generation = self
            .prefixes
            .index()?
            .get(prefix)
            .map(|entry| entry.generation)
            .unwrap_or_default();

        let floor = self.read_seq_floor(prefix).await?;

        {
            let mut index = self.prefixes.index()?;
            let entry = index.entry(prefix.to_owned()).or_default();
            if entry.generation == generation {
                entry.seq_floor = Some((floor, generation));
            }
        }

        Ok(floor)
    }

    /// Retire `seqs` from `prefix`: raise the durable sequence floor past the
    /// highest of them, delete their objects, then prune them from the index.
    /// Returns the number of objects deleted.
    ///
    /// The floor write is **write-ahead of the delete** (#77): a freed sequence
    /// name must never be reused, or a peer caching the old footer would serve
    /// stale byte ranges against a reborn object. Deleting can lower the listing
    /// max, so without the persisted floor a later `tail_next_seq` would hand
    /// the freed name back out. On a floor-write error this returns before
    /// deleting anything — the caller retries on the next tick rather than break
    /// the invariant.
    ///
    /// This and [`Self::retire_compacted`] are the only places segment objects
    /// are deleted (#286): expiry and the per-key rewrite retire through here,
    /// whole-segment compaction through the other, and both raise the floor
    /// before [`Self::delete_segments`], so no delete path can get the ordering
    /// wrong by omission.
    pub(super) async fn retire_segments(&self, prefix: &str, seqs: &[u64]) -> Result<u64> {
        let Some(max_seq) = seqs.iter().copied().max() else {
            return Ok(0);
        };

        _ = self
            .raise_seq_floor(prefix, max_seq + 1, max_seq + 1)
            .await?;

        self.delete_segments(prefix, seqs).await
    }

    /// Retire a merged run (DEV-675), and with it every settled compaction
    /// claim the floor already covers — or, with `sweep`, every settled claim.
    ///
    /// [`Self::retire_segments`] raises the floor to the retired maximum + 1,
    /// and a merge used to retire its own claim, which sits at the tail: so
    /// every merge rewrote `seq-floor.json`, and `gs://` paces that object at
    /// one write a second — at most one merge a second per prefix, whatever
    /// the merge cost. Here, when the floor has to move it moves to the
    /// index's resolved maximum + 1, every name this process has seen created,
    /// so the merges that follow over older segments find it already above
    /// their run and write nothing. The floor then moves about once per pass
    /// through the backlog: when the oldest run reaches the segments created
    /// since the last raise.
    ///
    /// A merge's claim is not retired with it any more; it stays until the
    /// floor next covers it. Claims are never selected into a run
    /// ([`Self::compact_prefix_segments`]), so leaving them behind cannot make
    /// a merge that rewrites a claim and makes another, which is how the naive
    /// version of this re-merged empty claims without end. A claim is *settled*
    /// once something was created above it, or once it is older than
    /// [`Self::COMPACTION_CLAIM_TTL`]: no producer yields to it
    /// ([`Self::yield_to_compaction_claim`] only looks at the tail) and its
    /// merged segment has landed or lost. The tail claim of a create still in
    /// flight is never swept.
    pub(super) async fn retire_compacted(
        &self,
        prefix: &str,
        seqs: &[u64],
        sweep: bool,
    ) -> Result<u64> {
        let (claims, resolved_max) = self.settled_claims(prefix)?;

        let needed = seqs
            .iter()
            .chain(claims.iter().filter(|_| sweep))
            .copied()
            .max()
            .map(|max| max + 1);

        let floor = match needed {
            Some(needed) => {
                let headroom = resolved_max.map_or(needed, |max| needed.max(max + 1));
                self.raise_seq_floor(prefix, needed, headroom).await?
            }

            None => return Ok(0),
        };

        let retired: Vec<u64> = seqs
            .iter()
            .copied()
            .chain(claims.into_iter().filter(|claim| *claim < floor))
            .collect();

        self.delete_segments(prefix, &retired).await
    }

    /// The settled compaction claims in this process's index for `prefix` (see
    /// [`Self::retire_compacted`]), with the index's resolved maximum.
    pub(super) fn settled_claims(&self, prefix: &str) -> Result<(Vec<u64>, Option<u64>)> {
        let index = self.prefixes.index()?;

        let Some(entry) = index.get(prefix) else {
            return Ok((Vec::new(), None));
        };

        let resolved_max = entry.resolved_max();
        let now = Self::now_ms();

        let claims = entry
            .segments
            .iter()
            .filter(|(seq, cached)| {
                Self::is_compaction_claim(&cached.footer)
                    && (resolved_max.is_some_and(|max| **seq < max)
                        || now.saturating_sub(cached.last_modified_ms)
                            >= Self::COMPACTION_CLAIM_TTL.as_millis() as i64)
            })
            .map(|(seq, _)| *seq)
            .collect();

        Ok((claims, resolved_max))
    }

    /// Delete `seqs`' objects and prune them from the index, once the caller
    /// has raised the floor past every one of them (#77).
    async fn delete_segments(&self, prefix: &str, seqs: &[u64]) -> Result<u64> {
        /// Segment objects deleted per bulk request — matches the S3
        /// `DeleteObjects` per-request key cap.
        const RETIRE_DELETE_CHUNK: usize = 1_000;

        let mut deleted: u64 = 0;
        let mut chunk: Vec<Path> = Vec::new();

        for seq in seqs {
            chunk.push(self.segment_location(prefix, *seq));

            if chunk.len() >= RETIRE_DELETE_CHUNK {
                deleted += chunk.len() as u64;
                self.delete_batches(std::mem::take(&mut chunk)).await?;
            }
        }

        if !chunk.is_empty() {
            deleted += chunk.len() as u64;
            self.delete_batches(chunk).await?;
        }

        self.index_prune(prefix, seqs)?;

        Ok(deleted)
    }
}
