# Testing and CI

## Running the suite

```shell
just test              # nextest over the workspace, then the doc tests
just test-workspace    # nextest only
just test-doc          # doc tests only
```

Nothing in the suite needs a running service. Every test builds its own
`StorageContainer` over `memory://`, so `just test` works on a laptop with no
Docker, no minio and no `.env`.

Run one test by name:

```shell
cargo nextest run --workspace --all-features -E 'test(test_name_here)'
```

## Running the storage suite against a real object store

`memory://` is the default, not the only option. Every test in `kodansu-storage`
builds its store from `TANSU_TEST_STORAGE_URL`, which defaults to
`memory://tansu/` (#357):

```shell
just test-storage                          # memory://tansu/, same as just test
just test-storage-minio                    # starts minio in compose, runs on s3://tansu/
just test-storage s3://my-bucket/          # any bucket, credentials from the AWS_* env
just test-conditional-put s3://tansu/      # only the conformance target
just test-conditional-put-azurite          # starts Azurite in compose, runs on az://tansu/
just test-audit-azurite                    # the offline audit against az://tansu/
just test-azurite                          # both of the above, which is what pr.yml runs
```

`test-conditional-put-azurite` is a recipe of its own rather than
`just test-conditional-put az://tansu/`, because the emulator needs
`AZURE_STORAGE_USE_EMULATOR=true` and the only place that could come from
silently is `.env`. It rewrites the account to Azurite's development pair and
the endpoint to localhost, so a stray copy in an operator's environment would
point a real deployment at nothing — `AWS_ENDPOINT` fails loudly when it is
wrong, this does not.

For the broker rather than the suite, `just broker-az` is the `broker-s3` shape:
Azurite in compose, the `tansu` container created, and
`--storage-engine=az://tansu/`.

Two helpers in `kodansu-storage/tests/common/mod.rs` make that work, and a new test
should use both rather than hardcoding a URL:

| helper | what it gives |
|---|---|
| `storage_url()` / `storage_url_with_query(q)` | the configured URL, with `q` merged into whatever query it already carries |
| `cluster_id()` | a fresh uuid per `build()` |

`cluster_id()` is the isolation. Every object the engine writes is keyed under
`clusters/{cluster}/`, so the cluster id *is* the per-test prefix — without it,
two tests that both create a topic called `pqr` are the same object in a shared
bucket. One id per `build()` and not per test, because that is exactly the
isolation `InMemory` gives today: a test that builds two containers keeps seeing
two unrelated stores.

`TANSU_TEST_STORAGE_URL` is deliberately not `STORAGE_ENGINE`. That is the
broker's own variable, `example.env` sets it to `s3://tansu/`, and the tests load
`.env` — so reusing the name would silently point the suite at a store that is
not running.

Running against minio by hand needs `AWS_ENDPOINT="http://localhost:9000"` in
`.env` (`example.env` ships the in-compose hostname, which does not resolve from
the host). `just test-storage-minio` overrides it for you.

Test logs are written per crate under `logs/`, one file per test thread. The
directories are tracked (each holds a `.gitignore`) because the test harness
creates the file, not the directory, and a missing directory fails the test
rather than the write.

## Wire fixtures

`kodansu-sans-io/tests/golden.rs` decodes and re-encodes, byte for byte, frames
captured off a real Apache Kafka broker. They live in `kodansu-sans-io/tests/wire/`,
one file per API, as hex: a request and the broker's response to it, for every
version of every API this broker advertises, each entry naming the image it came
off and the client id that sent it. The tests read the files and nothing else, so
the suite still needs no service. `kodansu-broker/tests/wire_fixtures.rs` asks a
broker on `memory://` what it advertises and fails on any version with no
capture, so adding a route, or a descriptor gaining a version, is red until the
capture is rerun.

To recapture (Docker, and only for this):

```shell
just capture-wire
git diff --stat kodansu-sans-io/tests/wire/
just test-workspace -E 'binary(golden) | binary(wire_fixtures)'
```

`kodansu-sans-io/examples/wire_capture.rs` does the work, with nothing but the
standard library and this crate, so `--all-targets` builds it without a new
dependency. It starts `apache/kafka:3.9.1` with a plaintext and a SASL/PLAIN
listener, and runs Kafka's own command line clients — topics, console producer
and consumer, consumer groups, configs, ACLs, transactions — inside the
container, pointed at a TCP proxy on the host that splits each direction on the
4-byte length prefix and pairs responses to requests by correlation id. The
broker advertises the proxy, so every connection a client opens goes through
it.

A client speaks the highest version both ends know, so one pass captures one
version per API. The others come from rewriting the broker's `ApiVersions`
answer on its way to the client, capping the APIs a script is for at a level,
and running the scripts again for each level from 0 up. What is recorded is the
broker's own bytes, before the rewrite. Two floors apply: Produce below v3 and
Fetch below v4 are never captured, as they carry the pre-v2 MessageSet this
broker neither decodes nor advertises (`kodansu-service/src/api.rs`), and
`Metadata` stops at v1, the oldest the Java client sends.

A version no script reaches — the Java client never sends it (`ListOffsets` v0,
`Metadata` v0, `SaslHandshake` v0), or only a broker does (`AddPartitionsToTxn`
v4 and v5) — is **synthesized**: the nearest captured request of the API is
decoded, re-encoded at that version and sent to the broker directly. The
response is still Kafka's; the request is this crate's encoding of a real one,
which the broker accepted. Its entry says `synthesized`.

Two images, because no single Kafka serves every version: 3.9 is the last line
with the oldest versions of everything (4.0 dropped them, KIP-896) and the
first with neither `ConsumerGroupHeartbeat` v1 nor `ConsumerGroupDescribe` v1.
The second run of the recipe captures those two off `apache/kafka:4.1.1` and
`--merge`s them into the files the first wrote. The 4.1 broker's own
`ApiVersions` v4 answer does not decode here (`maximum tagged fields exceeded`),
so on that run the proxy passes it through uncapped; v1 is what its clients
send anyway.

When a frame does not survive the round trip, the test names the file line and
the byte it differs at. A frame that is allowed not to — a known decoder gap —
goes in `EXCEPTIONS` in `golden.rs` with its reason, and the test fails again
once it round trips, so the list only shrinks. It is empty today.

## Coverage

```shell
just coverage          # summary in the terminal
just coverage-html     # browsable report, opens in a browser
just coverage-ci 90    # what CI runs: lcov + HTML + summary, floored at 90%
```

All three need `cargo-llvm-cov` and the `llvm-tools-preview` component:

```shell
cargo install cargo-llvm-cov --locked
rustup component add llvm-tools-preview
```

The `coverage` job on every PR publishes the line rate to the run summary and
attaches `lcov.info` plus the HTML report as the `coverage` artifact. It also
uploads to Codecov, but only if a `CODECOV_TOKEN` secret exists — the artifact is
the fallback and needs no third-party account.

The measured value is **90.98%** at the commit that took the two `Storage`
wrappers to 100% and 99% (#556's fifth and last milestone), up from 90.65% when
the four wire codecs in `kodansu-sans-io` went from 35-69% to 90-98%, 87.22% when
`kodansu-cli` went from 29% to 96%, 85.29% when `tansu-topic` reached 100% and
84.06% when #549 closed the orphan-bin hole. The floor below tracks it a point
back — the four steps before it left two, and #556's acceptance is a floor at
90.

What those codecs still do not cover is worth naming, because most of it is not a
gap a test closes. The residual in `de.rs` and `ser.rs` is mostly the version
machinery — arms that need a particular API key, at a particular version, on a
field with a particular nullability, and so are reachable only through a frame
that has one. The rest divides into two kinds of line that no assertion improves:
`debug!` arguments, which are not evaluated at all unless the test installs a
subscriber at debug level, and the `expecting()` impls, which `serde` calls only
to build a type-error message that these codecs never produce, because their
visitors are only ever handed a sequence.

Two files in `kodansu-cli` are deliberately left uncovered rather than excluded
from the denominator: `Cli::main`, which reads the real argv, and
`broker::Arg::main`, which serves until cancelled. Each says so in a doc comment citing #556. An
`--ignore-filename-regex` would make them invisible instead, and invisible is how
a `main` stops being counted at all.

Two lines of `kodansu-storage/src/null.rs` are all the fifth milestone left, and
they are the `PoisonError` arms of two `Mutex::lock` calls. Reaching them needs a
`Storage` method that panics while holding one of the engine's locks, and none
does: every closure under a lock is a `BTreeMap` operation. Named here for the
same reason the two `main`s above are — a line left uncovered on purpose is a
decision, and a decision nobody wrote down is indistinguishable from an
oversight.

`just coverage-ci` takes a floor and fails under it. The floor is a **ratchet**:
raise it as the real number rises, and never lower it to turn a red build green.
Lowering it is the one edit that makes the job decorative, because a change that
deletes the tests covering the code it touches is exactly what the floor is for.

Coverage is measured without `--all-targets`, unlike `test-workspace`. With it,
cargo builds the benchmark and example targets too and llvm-cov counts their
lines as uncovered source — a number that moves when you add a benchmark.

That excludes `[[bench]]` and `[[example]]`, and nothing else: `[[bin]]` targets
are in cargo's default target set, so an unrun binary still lands in the
denominator at 0%. #549 was that hole. `kodansu-sans-io/src/bin/bench.rs` was an
auto-discovered bin — the crate declares no `[[bin]]`, cargo picked the file up
from `src/bin/` by convention — that nothing built on purpose, ran or referenced,
and its 1955 uncovered lines were 5.5% of the workspace denominator and 26.6% of
all uncovered lines. Deleting it moved the real number from 79.44% to 84.06% and
`kodansu-sans-io` from 61% to 77%, which is why that crate used to read as the
worst-covered one in the tree and was not. A new `src/bin/*.rs` re-opens it, so
add one only if something runs it.

The number is not reproducible to the digit. Measured three times over the one
tree, the denominator held at 33 776 lines and the uncovered count came out 5383
on darwin, then 5375 and 5383 on two runs of the `coverage` job — ~8 lines, 0.03
points, of run-to-run jitter *within* a platform. #556's fifth milestone
measured it again on the larger tree and got the same answer — 3174 uncovered
lines on darwin, 3170 on a second run of the same command over the same commit,
and 3169 in this job on ubuntu: 5 lines and 0.01 points across two platforms and
three runs. That is why the floor sits under rather than at the
measured value, unlike `comments`' ceiling: a floor at the measurement would go
red on a re-run of a green commit. The point it sits under by is thirty times
that jitter, which is why closing one of the two costs nothing.

Doc tests are not counted. `cargo llvm-cov` can only instrument them on nightly,
and this workspace is pinned to a stable toolchain.

## Function length and branch count

Two clippy lints gate the size of a function, both turned on in #555 and both
configured in `clippy.toml`:

| lint | clippy group | default | here |
|---|---|---|---|
| `too_many_lines` | pedantic | 100 | **350** |
| `cognitive_complexity` | nursery | 25 | **34** |

Neither is in `clippy::all`, so neither ran until #555 — which is how ten
`DynoStore` methods reached 200-424 source lines with not one `#[allow]`
between them, and why `#[allow(clippy::too_many_lines)]` appeared ten times in
the tree suppressing a lint that was off. Those ten are gone; a suppression
that suppresses nothing reads as a gate and is not one.

Both numbers are a **ratchet set at the measured worst shipped function**, the
same construction as `comments`' ceiling and `coverage-ci`'s floor: green on
the commit that set them, red on the next function to cross either. 350 is
`ErrorCode`'s `Display` in `kodansu-sans-io/src/lib.rs`, one arm per error code.
34 is `expire_prefix_segments`, in `kodansu-storage/src/dynostore/retention.rs`
since #550 split that file. Lower both as #550's follow-ups land; raising either is the escape hatch, on the same
terms as the other two — say why the real number moved.

Unlike the other two ratchets there is no jitter to leave room for, so these
sit *at* the measurement rather than under it.

Clippy counts body lines after comments and blank lines are dropped, so it
reads lower than `wc -l` over the same span: #550's table says 424 for
`compact_prefix_segments` (394 after the split, which moved no line of it)
where clippy says 228. Quote the clippy number when
moving the threshold, or the two disagree by a factor of two.

The threshold is deliberately set on **shipped** code. Test and bench targets
can run over it, because a golden fixture is a byte table and a protocol test
is a script, neither of which shortens. Widening the threshold to swallow a
fixture table would gate nothing, so such a body carries an `#[allow]` on the
item instead. No test target carries one now: `kodansu-sans-io/tests/snappy.rs` carried one on the
whole file for a 1536-line body until its captures became hex constants behind
one shared assertion, and `kodansu-sans-io/tests/golden.rs` two, on 400-plus-line
`DescribeConfigs` fixtures, until its tables moved to the captured files under
`tests/wire/` (see [Wire fixtures](#wire-fixtures)).

#553 took the count down rather than the threshold up: the near-copies in
`kodansu-broker/tests/policy_compact_delete.rs` and the fixture tables written
out twice are gone, and the allows that cited it went with them. What is left
is what a capture costs to write down.

The generated protocol code is the other exemption. `kodansu-sans-io/build.rs`
emits two `From<Body>` impls of ~800 lines, one match arm per API key per
version, and the generator states the `#[allow]` itself: an attribute on the
`include!` does not reach the items it expands to.

## Conditional put

Everything that makes the broker stateless is a conditional put: offset
assignment is a create-only segment-sequence CAS, a group's composition is the
etag CAS in `update_group_generation` and its assignment a create-only write,
maintenance work-splitting is a per-prefix lease. `InMemory`
*emulates* those semantics behind a mutex; S3 implements them with
`If-None-Match`. `kodansu-storage/tests/conditional_put.rs` is the conformance
target that pins them, and it runs against whichever store
`TANSU_TEST_STORAGE_URL` names.

Verified green on `memory://`, on `s3://` against minio and on `az://` against
Azurite (`object_store` 0.14.1, `chainguard/minio`,
`mcr.microsoft.com/azure-storage/azurite`):

| property | how it is pinned |
|---|---|
| create-only | 16 concurrent creators of one key: exactly one wins, every loser is `AlreadyExists` |
| etag CAS | 16 writers race one version: one wins, every loser is `Precondition`, and the spent version stays spent |
| CAS is not a create | a version the store never issued, and a CAS against an absent key, are both `Precondition` — never a silent write. `invented_version()` builds that version in the shape the store refuses *on the wire*: an etag on S3 and Azure, a generation on GCS (#520) |
| etag stability | an unchanged object keeps its etag across repeated `head`/`get` and across unrelated writes in the same prefix, and a CAS against it still succeeds (the #111 GET-first skip depends on this) |
| conditional read | `If-None-Match` is `NotModified` on an unchanged object and returns the body once it changes |
| `UpdateError::Outdated` | a stale `update_group_generation` carries the value that won and its version, which is what the coordinator re-derives from rather than retrying blindly (#157) |

The whole `kodansu-storage` suite — 324 tests, not just the conformance target —
also passes on `s3://` against minio, twice in a row against an already-populated
bucket, which is what establishes that the per-test prefixing actually isolates.

**Azurite is the only one of the three that runs on every PR** (#420). minio's
run is nightly (`storage.yml`) and GCS has never had one, so before this the
per-PR evidence for conditional put was `InMemory` emulating it behind a mutex.
`just test-azurite` needs nothing but Docker, and the `azurite` job in `pr.yml`
feeds `all-green`.

That is a real gain and it is also the *whole* gain. What a green Azurite run
does not prove is below, and it is not a short list.

### At boot: the conditional-put probe (#597)

The conformance target pins the stores CI runs. It cannot pin the store an
operator points `s3://` at, and a store that *ignores* `If-None-Match: *` or
`If-Match` does not error — it overwrites. `ping()` succeeds, produce and fetch
work, and the damage turns up later as duplicated offsets and lost group state.

So every `s3`, `gs` and `az`/`abfss` store is probed when it is built, before
the prefix-shape seal (which is itself a create-only PUT replicas race for), on
a key of the replica's own — `__probe/conditional-put/<writer id>-<uuid>`,
outside every cluster's tree:

| step | request | a conforming store |
|---|---|---|
| 1 | create-only PUT | succeeds |
| 2 | create-only PUT, same key | `AlreadyExists` |
| 3 | PUT on a version it never issued (`invented_version()`'s shape) | `Precondition` |
| 4 | PUT on the version step 1 returned | succeeds |
| 5 | DELETE | — |

Step 2 or 3 succeeding refuses to start with `ConditionalPutRefused`, naming the
ignored header (`x-goog-if-generation-match` on `gs`) and the scheme; any other
error in steps 1–4 (`NotImplemented`, a `400`, bad credentials) is a refusal
carrying that error. `memory://` and `null://` are not probed. The outcome is an
INFO or ERROR line and `tansu_conditional_put_probes{scheme, outcome}`, with
`outcome` one of `conforming`, `skipped`, `if_none_match_ignored`,
`if_match_ignored` and `failed`.

`?skip_conditional_put_check=true` on the storage URL skips it, with a WARN on
every start. Only `true` skips: any other value warns and probes.

The probe is unit-tested against an `ObjectStore` wrapper that drops one
precondition at a time (`dynostore/tests/conditional_put_probe.rs`). It costs
four PUTs and a DELETE per store build; on `gs` the per-object rate limiter
spaces those PUTs about a second apart.

### One divergence between `InMemory` and S3

`InMemory`'s etag is a per-object **write counter**; S3's is the **MD5 of the
body**. Measured:

| | rewrite the same bytes | two keys, same bytes |
|---|---|---|
| `InMemory` | `"2"` becomes `"3"` | `"2"` vs `"4"` |
| S3 (minio) | `ee0cbdba…` stays `ee0cbdba…` | equal |

So on S3 an etag is content-addressed, and "the etag changed" is not evidence
that a write happened. The consequence is ABA: an object driven X to Y and back
to a byte-identical X presents its original etag again, and a CAS still holding
that etag succeeds despite two intervening writes, where `InMemory` would refuse.

Nothing in the engine depends on the difference today — `GroupDetail` carries
`inception` and `generation_id`, so byte-identical group state is not a state the
coordinator returns to — and the conformance target asserts the invariant both
stores do honour: the version a put hands back is usable for the next CAS
whichever way the store derives it. It is written down here because the
group-state decomposition adds per-generation CAS'd objects, and a small
`{generation, leader}` object is much likelier to cycle back to a previous
byte-identical value than `GroupDetail` is.

## Group scale

`just test-group-scale` drives `GROUPS × MEMBERS` consumers through the full
KIP-394 dance across `REPLICAS` coordinators over one shared store, and asserts
convergence, a formation write budget, and a **steady-state window that costs
nothing**. Every replica drives every group: there is no owner and no
configuration (#360). It is the exit criterion for the group-state
decomposition (#359), on the shape that made the 1500-topic deployment wedge —
many groups at once, not one.

`#[ignore]`d in the suite: it is wall clock rather than a regression gate, and
`.github/workflows/storage.yml` runs it nightly. The size is environment-driven,
so a laptop can run a slice of production:

```shell
TANSU_SCALE_GROUPS=8 just test-group-scale
```

| Variable | Default | |
|---|---|---|
| `TANSU_SCALE_GROUPS` | 64 | |
| `TANSU_SCALE_MEMBERS` | 16 | the group size that never converged |
| `TANSU_SCALE_REPLICAS` | 10 | the deployment's broker count |
| `TANSU_SCALE_PUT_BUDGET_PER_MEMBER` | 8 | writes of `generation.json` a group may cost to form |
| `TANSU_SCALE_DEADLINE_SECS` | 120 | per-member, only reached on failure |

The object the budget counts is `generation.json`, and it counts **attempts**:
a conditional PUT the store rejects on its precondition is still a request it
charged for. `{group}.json` is not written at all any more, so counting it would
be asserting zero of nothing.

Measured at the default size, 1024 members converging: **~5010 formation
attempts, 1024 landed, 0 steady-state writes.**

1024 landed writes is 64 groups × 16 members — one CAS per member, which is the
floor for admitting them one at a time. The members race for those 1024 slots
and are rejected ~4000 times on the way. **Formation conflicts are budgeted
rather than forbidden**: N members racing to add themselves to one document is a
race, and the CAS is what resolves it. Nothing serializes them any more — the
per-group in-process lock went with the rest of the per-group state (#360), so
members served by the same replica race exactly as members on different ones do.
That is the trade the autoscaling story is bought with, and it is paid once per
rebalance rather than continuously.

What is asserted as an exact zero is the *steady state*. After convergence every
member heartbeats several times from the replica it entered through, and across
all 64 groups that must produce no write of `generation.json` beyond the sweep's
own stamp, no CAS conflict, and no listing of member documents. That is the
regime a deployment lives in, and it is the property that used to require an
owner.

## What is not covered

**Azure, as opposed to Azurite — three exclusions, and the first is the sharp
one.** The `azurite` job in `pr.yml` is the only per-PR evidence we have of a
conditional put against a real implementation, which makes it tempting to read a
green badge as "Azure is tested". It is not.

1. **`list_with_offset` is not exercised at all.** `object_store` detects the
   emulator and bypasses `startFrom`, falling back to client-side filtering over
   a full listing (`azure/mod.rs`, citing Azurite#2619). So the tail-offset
   listing `scan_from` depends on for its O(new) prefix-index refresh is the one
   thing the emulator structurally cannot check — and a client-side filter
   returns the *same set*, so nothing goes red. Answered against a real HNS
   account instead (#417): `startFrom` is honoured server-side and is
   **inclusive**, which `object_store` compensates for by dropping the leading
   exact match.
2. **Azurite has no hierarchical namespace**, so nothing here covers ADLS Gen2
   as such: not directory entries in listings, not the directory residue a
   delete leaves behind, not Blob Batch on HNS, not the `/`-sorts-lowest
   ordering. All four were answered by hand, once, against a real HNS account
   (#417, findings in `docs/rfc-adls.md` §4 and §5) — and "once, by hand" is
   exactly as durable as it sounds. **That is now permanent**, per the decision
   above: those four answers describe `object_store` 0.14.1 against a real
   account on 3 September 2026, and no job will notice if one changes. When the
   Azure client changes, or before promoting the backend past experimental,
   reproduce the spike from `docs/rfc-adls.md` §4 and §5 — they record the
   method as well as the results, because the harness was throwaway and is not
   in the tree.
3. **It does not throttle.** Azure throttles at account and storage-partition
   level, which is the failure shape the `abfss` arm's retry budget is written
   against (`lib.rs`, the S3-shaped 32/300 s). Nothing here tests that budget.

A fourth, from #419 and worth stating because it changes what a smoke test is
worth: a broker **reads its own writes from its own `PrefixIndex`** and never
reads a segment footer back. So a single-process produce-then-consume passes on
Azure even with the suffix-range translation removed entirely. Any read-path
check has to involve a second broker over the same container, or a restarted one
— `just broker-az`, produce, restart, consume is the smallest version that
actually exercises it.

**GCS.** `gs://` is a supported target and every test in the conformance target
runs against it unchanged — that is the whole point of the URL being a parameter
— but no run of it has ever been observed against Google's own service.
Generation preconditions remain assumed rather than observed *on the wire*; what
the semantics **are** is covered without a bucket, by
`dynostore::tests::gcs_generation` over a store that conditions on the generation
and drops it from listings the way `object_store` does. That closes the part of
the gap that is a semantic difference rather than a behaviour under load.
`docs/gcs.md` says which is which.

"Runs unchanged" was nominal until #520 and is now true. Two of the ten
assertions built a version the store never issued as an etag with no generation,
which is what S3 and Azure refuse with `412` — GCS refuses it *in the client*,
with `Generic { MissingVersion }`, before a request is sent. So those two
measured `object_store` rather than the store and would have failed against a
real bucket just as surely as against an emulator. `invented_version()` in
`conditional_put.rs` now builds the invented version in the shape the store under
test refuses on the wire: `x-goog-if-generation-match: 1` on `gs://`, since GCS
generations are microsecond timestamps and `1` is never issued.

Two emulators have been tried. Neither works today, and the reasons are worth
recording in detail so nobody re-derives them a fifth time (#357, #429, #520):

- `object_store` **does** support pointing at one with no code change: a service
  account file containing `{"gcs_base_url": "...", "disable_oauth": true}` is
  read by `GoogleCloudStorageBuilder::from_env`, so `GOOGLE_SERVICE_ACCOUNT_KEY`
  alone redirects the engine. `GOOGLE_SKIP_SIGNATURE=true` does **not**: the
  builder still wires the IMDS token provider and the put goes to
  `169.254.169.254`.
- **The API is what matters, and only for some verbs.** `object_store` 0.14's
  GCS client puts, gets, lists and deletes through the **XML** API — `PUT
  /{bucket}/{object}` with `x-goog-if-generation-match`, `GET
  /{bucket}?list-type=2`, `DELETE /{bucket}/{object}`. Nothing it does on this
  path touches the JSON API, so an emulator's JSON coverage buys nothing here.
- `fake-gcs-server` gained generation preconditions in July 2026 (upstream
  fsouza/fake-gcs-server#2260, #2308), so the semantics are not the obstacle
  there — but it answers every XML write `400 invalid uploadType`, routing it to
  its JSON upload handler. Measured against `fsouza/fake-gcs-server:latest` on
  2026-08-09 (10 of 10 conformance tests fail on the write) and again on
  2026-09-04, unchanged.
- **`googleapis/storage-testbench` is three small changes away**, and they are
  changes to *its* fidelity to GCS rather than accommodations of this fork.
  Google's own emulator implements the XML `PUT` *including the precondition*: a
  second `x-goog-if-generation-match: 0` answers `412` with
  `"x-goog-if-generation-match validation failed. Expected = 0 vs Actual = ..."`.
  Measured 2026-09-07 against `main` at `20d12d8` — `pip show` reports `0.45.0`
  because `setup.py`'s version is unbumped, so do not read that as an old
  release:

  | gap | what it does | where |
  |---|---|---|
  | XML `PUT` answers with neither `ETag` nor `x-goog-generation` | `object_store` fails `Metadata { MissingEtag }` before it can read the precondition result | `testbench/rest_server.py`, `xml_put_object` — which holds the blob and both values |
  | the object etag is `md5(metageneration)`, and an XML `PUT` creates a fresh object at metageneration 1 | every write hands back the *same* etag, so "an unchanged object keeps its etag" and "a write that changed the object moved it" cannot both hold. Real GCS moves the etag on every generation | `gcs/object.py`, `_metadata_etag` |
  | XML `GET` ignores `If-None-Match` | `200` and a body where GCS answers `304`; `make_xml_preconditions` handles only the generation and metageneration headers | `testbench/rest_server.py`, `xml_get_object` |

  Patched locally, those three take the conformance target from *cannot run* to
  **10 of 10 green on `gs://`**. That is the measurement behind #520 — 16 lines
  in the emulator, none of them in this repository.

**What is not in the way, contrary to #520 as filed:** the missing XML bucket-list
route (`GET /{bucket}?list-type=2` is `404`) and the missing XML `DELETE`
(`405`). The conformance target issues **zero** list requests and zero deletes —
including its `Storage`-trait half, because `sealed_prefix_shape()` is a
create-only `PUT` and a `GET`, not a listing. All four `Storage` tests pass with
the list route still `404`. Listing and deleting are what block the *whole*
`kodansu-storage` suite on `gs://` (`just test-storage gs://tansu/`), which is a
larger and separate ask.

Reproducing the measurement needs Python **3.11** — grpcio has no 3.14 arm64
wheel — and the bucket to exist:

```shell
python3.11 -m venv /tmp/tb && /tmp/tb/bin/pip install \
  git+https://github.com/googleapis/storage-testbench.git
GOOGLE_CLOUD_CPP_STORAGE_TEST_BUCKET_NAME=tansu /tmp/tb/bin/python -m testbench --port 9099
```

That environment variable is not optional dressing: without it the testbench
creates no bucket and every XML `PUT` is `404 Bucket tansu does not exist`, which
looks exactly like a missing route. Then

```shell
export GOOGLE_SERVICE_ACCOUNT_KEY='{"private_key":"private_key","private_key_id":"x","client_email":"x","disable_oauth":true,"gcs_base_url":"http://localhost:9099"}'
just test-conditional-put gs://tansu/
```

Probing it by hand needs `-H "Content-Type: application/octet-stream"` on the
`PUT`: with curl's default the testbench form-parses the body and stores zero
bytes, so the object reads back empty and the gap looks like a media bug.

The other route that closes this is pointing the `object-store` job in
`.github/workflows/storage.yml` at a real `gs://` bucket.

**Decided 3 September 2026: that is not happening.** No nightly runs against
real credentials, on `gs://` or `az://`. It is a decision rather than a backlog
item, so `gs://` generation preconditions stay assumed for as long as the arm
exists, and `STORAGE_TEST_AWS_*` stays unset — the `object-store` job is there
for an operator who brings their own bucket to a `workflow_dispatch`, and skips
otherwise.

Worth re-checking if `object_store` moves its GCS writes to the JSON API, if
`fake-gcs-server` implements the XML upload path, or if `storage-testbench` takes
the three changes above. Any of the three reopens the emulator route, which the
decision above does not close — it closes the *credentials* route. The third is
the nearest, and it is the only one where the work is small and known.

**Real S3, as opposed to minio.** The `object-store` job is
`workflow_dispatch`-only and skips itself unless `STORAGE_TEST_AWS_*` secrets
exist, so as things stand the S3 evidence is minio's. minio is a real HTTP
implementation of `If-None-Match` rather than an emulation in the same process,
and `object_store` maps the `412` it returns exactly as it maps AWS's, so this is
a much smaller gap than the one before it — but it is not zero, notably around
throttling and read-after-write on a bucket under load.

**The engine's own unit tests.** Three sites inside `kodansu-storage/src` still
name `memory://` and should: two in `lib.rs` assert that the `memory://` scheme
parses and that deprecated URL keys still build, which is a statement about URL
handling rather than about a store. The one exception is a unit test in
`src/service/delete_groups.rs`, which builds a real store and cannot reach
`tests/common`; it runs on `memory://` only.

**No client library, of any language, is driven against a broker.** The suite
calls the services directly through `rama`, so what it can check is that a
response matches this repo's reading of the message definition — not that a
client accepts it. #515 is what that costs: `GetTelemetrySubscriptionsResponse`
documents `ClientInstanceId` as "assigned client instance id if ClientInstanceId
was 0 in the request, **else 0**", the service implemented that sentence, and
`kodansu-storage/tests/get_telemetry_subscriptions.rs` asserted the 0. It read as
a conformance test. It was a transcription of the same misreading, so it would
have passed forever — while every Java client in the fleet, from `alpha.5` on,
took an `IllegalArgumentException` out of `poll()` 300 s after start, because
the reference client rejects that field non-zero unconditionally.

The lesson is narrower than "add a Java client to CI": a test written from the
same document as the code under test is one statement, asserted twice. Where the
reference implementation and the message definition can disagree — and KIP-714
is not the only place they do — read `apache/kafka`, and say in the test which
one is the contract.

Driving a real client is still the only thing that would have caught it, and it
does not need CI to be useful. #515 was verified by hand this way, and the recipe
is short enough to repeat:

```shell
cargo build --bin kodansu --features dynostore
target/debug/tansu broker --storage-engine=memory://tansu/ &
# a JDK, kafka-clients on the classpath, a KafkaConsumer polling in a loop,
# org.apache.kafka.common.telemetry at DEBUG, left running for 340 s
```

Two subscription intervals is the shortest run that proves anything here,
because the first `GetTelemetrySubscriptions` carries a zero id and the second
carries the assigned one — the whole defect is in the difference. `340 s`
rather than `340 ms` is why no unit test was ever going to be the thing that
found it.

**`tansu-topic` was here, and is not any more.** It sat at 0% — a thin shell
over code that is covered, with no test that would notice if the shell stopped
delegating. #556's second milestone put it at 100% by driving the real
`Topic::main` against an in-process broker over `memory://` rather than unit
testing the builders, because "the shell stopped delegating" is precisely what
a unit test cannot see.

Two things that pass came out of writing it, and both are worth copying. A
first `create_carries_its_configs` asserted only `ErrorCode::None` and was
**vacuous**: deleting the whole config map from `Create::main` still passed it,
because a create with no configs is equally valid — it reads the configs back
with `DescribeConfigs` now. And the no-broker case took **72 s** of connection
backoff until `#[tokio::test(start_paused = true)]` took it to 0.03 s, the same
rig #359 built for the coordinator tests.

`tansu-perf` and `tansu-otel` used to sit in this paragraph alongside it, and
`tansu-proxy` — 2 800 lines with no integration test — should have. All three
were deleted instead: nothing in this fork deployed, documented or benchmarked
with them, so the honest fix for their coverage was removal, not tests.

## CI layout

`pr.yml` is the only workflow that runs on pull requests. `publish.yml` runs on
`v*` tags, and `storage.yml` runs nightly and on `workflow_dispatch`.

`storage.yml` is where the object store gets a service. It is off the PR path on
purpose: `test` in `pr.yml` is the required check, so a Docker-dependent job
upstream of it would add minutes to every PR to establish something that only
changes when `object_store` or the store itself does. The conformance target
still runs on every PR — against `memory://`, as an ordinary workspace test
costing ~30ms — and `storage.yml` is what re-runs it where the semantics are
real.

| job | what it establishes |
|-----|--------------------|
| `fmt` | `cargo fmt --check` |
| `comments` | non-doc comment density, ratcheted (#540) — not a test, and the only job here needing no toolchain |
| `clippy` | lints, and by construction type-checks everything `cargo check` would |
| `check-no-default-features` | every crate still compiles with its optional features off |
| `build-storage` | the binary links |
| `test` | nextest over the workspace, plus doc tests |
| `azurite` | the conformance target against a real `If-None-Match`, not an emulation of one, plus the offline audit against a store that refuses a suffix range |
| `coverage` | line coverage, floored |
| `all-green` | one status summarising the eight above |

`azurite` is the one exception to the paragraph above, and it is
worth being precise about why. It is Docker-dependent, so it is deliberately not
upstream of `test` — it feeds `all-green` only, and becomes enforced when branch
protection moves. What earns it a place on the PR path at all is that no other
job can establish what it establishes: every other test in the workspace runs on
`memory://`, and conditional put is precisely where `InMemory` and a real store
diverge. It is also cheap, because Azurite needs no credentials and no bucket
setup beyond one signed REST call (`etc/azurite-container.py`).

The second target it carries is there for a related reason: `memory://` is the
one storage URL that does not name a *shared* store, so
`kodansu-storage/tests/audit.rs` cannot walk a broker's log over it — each
resolution of `memory://` is a fresh `InMemory`. Azurite is the cheapest store
two processes can share, and it happens to be the backend where the audit was
broken (#531).

Read the Azure exclusions under *What is not covered* before treating it as
evidence about ADLS Gen2. It is evidence about conditional put.

There is no `check` job: `clippy` runs over the same `--workspace --all-features
--all-targets` selection and type-checks before it lints, so a separate
`cargo check` was a second full compile of the workspace that could not fail on
its own.

### The required check

Branch protection on `main` requires `test` and nothing else. That is why `test`
has a `needs: [fmt, clippy]` gate — a required check is the only thing branch
protection enforces, so anything not upstream of it can go red and still merge.

`all-green` exists to replace that arrangement. Point branch protection at it and
every job is enforced at once, at which point `test`'s gate can be deleted and
the tests start at T+0 instead of ~1m35s in:

```shell
gh api -X PATCH \
  repos/Popsink/kodansu/branches/main/protection/required_status_checks \
  -f 'checks[][context]=all-green'
```

### Nextest profiles

`.config/nextest.toml` leaves the default profile alone — that is what `just
test` uses locally, where a contended laptop inflates wall-clock across the board
and a timeout would fire on contention rather than on a real problem.

CI selects `NEXTEST_PROFILE=ci`, which names every test over 30s on every run and
prints slow and failing tests rather than the hundreds of passing ones.

### Where the time goes

Measured on a green PR (8-core runner), `just test` is 197s:

| phase | time |
|-------|------|
| compile | 102s |
| nextest run (813 tests) | 64s |
| doc tests | 30s |

The nextest phase is already close to its floor: the slowest single test is 58s,
so the 813 tests cost 64s wall. Sharding across runners would buy at most ~35s
and cost a full compile per shard.

That 58s floor is four tests — `new_cg::churn_of_{08,16,24,32}_members` (then named
`consumer_next_action_{08,16,24,32}c`) —
which drive a consumer group simulation through `LatencyIntroducingLayer`, i.e.
real `tokio::time::sleep` calls. `#[tokio::test(start_paused = true)]` takes
`churn_of_08_members` from 48s to 0.14s, but it then fails: the group
coordinator ages member sessions off `SystemTime::now()`, which does not advance
under a paused clock, so transient members are never evicted and the assertion on
a settled generation fails. Wall-clock is load-bearing there until session expiry
measures on a clock the test can move — and `SystemTime` is the deliberate choice
for state shared between stateless brokers, so that is not a small change.
