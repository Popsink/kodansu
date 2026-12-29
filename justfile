set dotenv-load := true

default: fmt copyright build test clippy

cargo-build +args:
    cargo build {{ args }}

clean-workspace:
    cargo clean --workspace

license:
    cargo about generate about.hbs > license.html

# Check every .rs file's copyright notice against copyright.toml. See docs/copyright.md.
copyright:
    python3 .github/scripts/check-copyright.py

copyright-fix:
    python3 .github/scripts/check-copyright.py --fix

# Lines git blame still attributes to upstream tansu, per inherited file and per
# crate (Popsink/data-plane#5878). Needs full history. See docs/copyright.md.
defork-report:
    python3 .github/scripts/defork-report.py

# Fail if a file outside copyright.toml `inherited` holds an upstream line.
defork-check:
    python3 .github/scripts/defork-report.py --check

build profile="dev" features="dynostore" bin="kodansu": (cargo-build "--profile" profile "--timings" "--bin" bin "--no-default-features" "--features" features)

build-storage: clean-workspace (build "dev" "dynostore")

build-examples: (cargo-build "--examples")

release: (cargo-build "--release" "--bin" "kodansu" "--no-default-features" "--features" "dynostore")

test: test-workspace test-doc

test-workspace *args: (nextest "run" "--workspace" "--all-targets" "--all-features" "--no-fail-fast" "--exclude" "fuzz" args)

nextest *args:
    cargo nextest {{ args }}

test-doc:
    cargo test --workspace --doc --all-features

# Recapture `kodansu-sans-io/tests/wire/` off a real Apache Kafka (DEV-812): the
# frames `tests/golden.rs` round trips. Needs Docker, and only this recipe does;
# the tests read the committed files. The keys are every API the broker
# advertises (`kodansu-broker/tests/wire_fixtures.rs` fails when they drift),
# plus OffsetForLeaderEpoch (23) and ListTransactions (66), which the fixtures
# this replaced covered. 3.9 serves every version the descriptors declare but
# the KIP-848 group APIs' v1, which only 4.x has; the second run merges those
# in. See docs/testing.md.
capture-wire:
    cargo run --package kodansu-sans-io --example wire_capture -- \
      --keys 0,1,2,3,8,9,10,11,12,13,14,15,16,17,18,19,20,21,22,23,24,25,26,28,29,30,31,32,36,42,44,46,48,49,50,51,60,66,68,69,75
    cargo run --package kodansu-sans-io --example wire_capture -- \
      --image apache/kafka:4.1.1 --merge --keys 68,69

# The `kodansu-storage` suite against whatever object store `url` names (#357).
#
# `TANSU_TEST_STORAGE_URL` is what every test in the crate builds from, defaulting
# to `memory://tansu/` — which is what `test-workspace` above runs, and why it
# needs no service. Isolation comes from a per-`build()` cluster id, so one bucket
# holds any number of concurrent runs.
#
# No `--all-targets`: the criterion benches in this crate are a target, not a
# test, and building them here buys nothing.
test-storage url="memory://tansu/":
    TANSU_TEST_STORAGE_URL="{{ url }}" \
      cargo nextest run --package kodansu-storage --all-features --no-fail-fast

# Just the conditional-put conformance target, which is the whole reason the URL
# is a parameter: `InMemory` emulates create-only and etag CAS, S3 implements them
# with `If-None-Match`, and this is where a divergence between the two shows up.
test-conditional-put url="memory://tansu/":
    TANSU_TEST_STORAGE_URL="{{ url }}" \
      cargo nextest run --package kodansu-storage --all-features -E 'binary(conditional_put)'

# The same conformance target against Azurite — the first backend where it runs
# on every PR rather than nightly or never (#420, docs/testing.md).
#
# A recipe of its own rather than `just test-conditional-put az://tansu/`,
# because that form would need `AZURE_STORAGE_USE_EMULATOR` in the caller's
# environment, and the one place it could come from silently is `.env` — see
# `broker-az` for why that is the wrong place for it.
#
# Read `docs/testing.md` before trusting a green run here. It proves conditional
# put against a real implementation of `If-None-Match`, which is more than S3 or
# GCS get today; it proves nothing about `list_with_offset`, hierarchical
# namespace or throttling.
test-conditional-put-azurite: az-up
    AZURE_STORAGE_USE_EMULATOR=true TANSU_TEST_STORAGE_URL="az://tansu/" \
      cargo nextest run --package kodansu-storage --all-features -E 'binary(conditional_put)'

# The offline audit against Azurite, which is the only automated proof that
# `tansu audit` can read a footer out of an Azure store at all (#531).
#
# Every read the audit makes is a suffix GET and `object_store` refuses one
# against Azure *client-side*, so this fails without the `SuffixRange` wrap even
# though the emulator never sees the request. That client-side refusal is the
# whole defect, which is why an emulator with no hierarchical namespace is
# nevertheless the right place to catch it.
test-audit-azurite: az-up
    AZURE_STORAGE_USE_EMULATOR=true TANSU_TEST_STORAGE_URL="az://tansu/" \
      cargo nextest run --package kodansu-storage --all-features -E 'binary(audit)'

# Every target that runs against Azurite, which is what `pr.yml` runs. `az-up`
# tears compose down and back up, so the two cannot simply be listed as
# dependencies of one recipe — the second would restart the container under the
# first.
test-azurite: az-up
    AZURE_STORAGE_USE_EMULATOR=true TANSU_TEST_STORAGE_URL="az://tansu/" \
      cargo nextest run --package kodansu-storage --all-features \
      -E 'binary(conditional_put) + binary(audit)'

# Many groups at once: the program exit criterion for #359.
#
# `#[ignore]`d in the suite because it is wall clock rather than a regression
# gate. Size comes from the environment — `TANSU_SCALE_GROUPS`,
# `TANSU_SCALE_MEMBERS`, `TANSU_SCALE_REPLICAS`:
#
#     TANSU_SCALE_GROUPS=8 just test-group-scale
test-group-scale *args:
    cargo nextest run --package kodansu-broker --all-features \
      -E 'binary(group_scale)' --run-ignored all {{ args }}

# What GCS costs that S3 does not, on a laptop, with no bucket.
#
# Two things: the fetch path is one serial ranged GET per segment, so its wall
# clock is N x per-GET latency and GCS is where that first crosses a client
# timeout; and the `gs` arm wraps the store in a 1-put/s/object rate limiter
# whose cost is a *local* delay, so it is observable with no bucket either.
#
# `#[ignore]`d because it is wall clock rather than a regression gate: ~95s,
# most of it the group-formation case.
test-gcs *args:
    cargo nextest run --package kodansu-storage --all-features \
      -E 'test(dynostore::tests::gcs::)' --run-ignored all --no-capture {{ args }}

# The storage suite against minio, the closest thing to S3 that runs on a laptop.
#
# Deliberately NOT on the PR path: it needs Docker, and `pr.yml`'s `test` job is
# the required check. `.github/workflows/storage.yml` runs this nightly.
#
# `AWS_ENDPOINT` is overridden because `.env` ships the in-compose hostname
# (`http://minio:9000`), which does not resolve from the host.
test-storage-minio: s3-up
    AWS_ENDPOINT="http://localhost:9000" AWS_ALLOW_HTTP="true" \
      TANSU_TEST_STORAGE_URL="s3://tansu/" \
      cargo nextest run --package kodansu-storage --all-features --no-fail-fast

# The crates and features coverage is measured over. Deliberately the same set
# `test-workspace` runs, minus `--all-targets`: measuring a different set to the
# one CI tests would report a percentage that no run can reproduce.
#
# `--all-targets` is dropped because it makes cargo build the benchmark and
# example targets too, and llvm-cov then counts their lines as uncovered source.
# Note what that does *not* buy: `[[bin]]` targets are in cargo's default set, so
# dropping `--all-targets` leaves them in. #549 was exactly that hole — an
# auto-discovered `kodansu-sans-io/src/bin/bench.rs` nothing ran, 1955 uncovered
# lines, 5.5% of the denominator. A new `src/bin/*.rs` re-opens it.
# `--exclude fuzz` is here for the same reason as in `test-workspace`: the crate
# needs a C++ libfuzzer toolchain that is not always present.
coverage-scope := "--workspace --all-features --no-fail-fast --exclude fuzz"

# Line coverage in the terminal.
coverage *args:
    cargo llvm-cov nextest {{ coverage-scope }} {{ args }}

# Coverage as a browsable report: the one that answers "what is not covered".
coverage-html:
    cargo llvm-cov nextest {{ coverage-scope }} --html --open

# The floor is a ratchet, not a target. It exists so a change cannot quietly
# delete the tests covering the code it touches; raise it when the real number
# moves up, never lower it to make a red build green.
#
# Instrument once, report three ways off the same profraw set: lcov for Codecov,
# a summary for the job summary, and HTML for the artifact. See docs/testing.md.

# CI entry point: coverage as lcov + HTML + a summary, failing under floor%.
coverage-ci floor="0":
    cargo llvm-cov clean --workspace
    cargo llvm-cov nextest --no-report {{ coverage-scope }}
    cargo llvm-cov report --lcov --output-path lcov.info
    cargo llvm-cov report --html --output-dir coverage-html
    cargo llvm-cov report --json --summary-only --output-path coverage-summary.json
    cargo llvm-cov report --summary-only --fail-under-lines {{ floor }}

doc:
    cargo doc --all-features --open

cargo-fuzz +args:
    cargo +nightly fuzz {{ args }}

fuzz-request-decode: (cargo-fuzz "run" "fuzz_request_decode" "--" "-max_total_time=60")

fuzz-member-metadata: (cargo-fuzz "run" "fuzz_member_metadata" "--" "-max_total_time=60")

fuzz-generate-seed: (cargo-fuzz "run" "--package" "fuzz" "--bin" "generate_seeds")

check:
    cargo check --workspace --all-features --all-targets

# Every crate must still build with its own optional features OFF.
#
# Nothing checked this, and a re-export that had lost its `#[cfg]` sat broken for
# as long as it took someone to build a single crate on its own — the failure
# surfaces in a crate you did not touch, pointing at a line you did not write.
# Every other invocation here passes `--all-features`, so the gap was invisible.
#
# `fuzz` needs a C++ libfuzzer toolchain that is not always present. `tansu` is
# the binary, and its only feature gates the dependencies it is made of
# (`dep:kodansu-broker`, `dep:kodansu-cli`, `dep:kodansu-storage`), so building it
# without them is not a thing to ask for.
check-no-default-features:
    cargo check --workspace --exclude fuzz --exclude kodansu --no-default-features --all-targets

clippy:
    cargo clippy --workspace --all-features --all-targets -- -D warnings

fmt:
    cargo fmt --all --check

# Non-doc comment density over the Rust sources, and the gate on it (#540).
#
# The rule it enforces is in CLAUDE.md: `///` and `//!` are API documentation
# and encouraged, a `//` inside a body has to say WHY, and the default is no
# comment. `etc/comments.awk` carries the counting model and the reasoning for
# each of its exemptions.
#
# The ceiling is a ratchet, not a target — the same argument as `coverage-ci`
# below it, with one difference in how tight it is set. Coverage's floor sits a
# point under the measured number because that measurement jitters by ~8 lines
# run to run (#549 measured it three times over one tree). This one does not
# jitter at all, and a tenth of a point here is ~107 lines of narration, so the
# ceiling is the measured value itself — 2.95488155%, rounded up at the last
# digit to the 2.9549 below, which is a tenth of a line of headroom. One added
# line of uncited narration fails; a line of rustdoc, a line of code, a trailing
# comment, or a narration block citing an issue does not.
#
# So a change that legitimately adds narration has to raise this number and say
# why the real one moved — that is the whole mechanism, not a workaround for it.
# Never raise it to turn a red build green.
#
# The ratio is non-doc over (non-doc + code), so **deleting code raises it**.
# That is not a corner case, it is the common one, four deletions running, and
# the numerator has not risen once across them:
#
#   #549  -2341 lines, unrun bin        3199 -> 3199   2.80887531 -> 2.86782372
#   #552  -1989 lines, skipped tests    3199 -> 3199   2.86782372 -> 2.91581595
#   #552   -843 lines, the harness      3199 -> 3192   2.91581595 -> 2.93223344
#   #551  -1695 lines, five delegations 3192 -> 3192   2.93223344 -> 2.97101584
#
# A deletion that trips this gate is the gate working off a smaller tree, not
# narration anyone wrote, and the honest response is to re-ratchet at the new
# measured value. Check the numerator first.
#
# It moves the other way too, and the ratchet follows: #556's `tansu-topic`
# tests added 231 lines of code and no uncited narration, taking the real
# number 2.97101584% -> 2.96464163%. Tightening to 2.9647 is not the same edit
# as raising it — slack left behind a deletion is slack the next change spends
# without saying so.
#
#   #560   +342 lines, compact,delete   3192 -> 3192   2.96464163 -> 2.95528192
#
# #560 restored the `compact,delete` scenario #552 deleted, as three broker
# tests over shared helpers. Its narration is rustdoc on the test functions —
# the scenario table and why the object store's answers differ from the
# backends #96 removed — which is outside the ratio, so only the denominator
# moved.
#
#   #553  -4489 lines, fixtures stated once  3192 -> 3180  2.95528192 -> 3.07219662
#
# The largest of the deletions and the largest single move this number has
# made. #553 merged `decode.rs`, `encode.rs` and `codec.rs` into one
# `golden.rs` — 43 of `encode.rs`'s 44 tables and 44 of `codec.rs`'s 46 were
# byte-identical to a `decode.rs` table — and rewrote `compact_only` against
# the helpers the other three cases in its file already use. Both are
# comment-free literals coming out of the denominator; the numerator fell 12
# because four file-level `#![allow]` blocks citing #553 went with them.
#
#   #567-#569 +2299 lines, cache owner, cli, codecs
#                                       3180 -> 3164  3.07219662 -> 2.99077435
#   #556   +432 lines, the wrappers     3164 -> 3182  2.99077435 -> 2.99504904
#
# Three PRs' worth of slack, re-ratcheted here rather than at each of them: the
# ceiling stayed at #553's number while the tree grew back 2299 lines of code
# and *lost* 16 lines of narration, so 0.08 points of the headroom below was
# never anything anyone wrote. #556's fifth milestone is the +18 on the second
# line — the `//` inside the two wrapper suites saying which assertion is
# falsifiable and why — and 2.9951 is the measurement with those 18 in it.
#
#   #550   +203 lines, dynostore split  3182 -> 3182   2.99504904 -> 2.98737267
#
# The first move made by a change that neither added nor deleted a line of
# narration: #550 cut `dynostore.rs` into 18 modules, and the +203 is what a
# split costs in code — an `impl DynoStore {` and its brace, a `use super::*;`
# and a licence header per file, plus six delegations out of `impl Storage`.
# The `//!` each new module opens with is rustdoc, outside the ratio. The
# numerator is unchanged to the line because every `//` in this PR moved rather
# than appeared.
#
#   #573   +311 lines, the cache gauge 3182 -> 3182   2.98737267 -> 2.98157831
#
# The second move made by a change that neither added nor deleted a line of
# narration, and the first where that is true of a change with a new file in
# it. #573 records `tansu_cache_entries` from the index walk as well as the
# maintenance tick, which is one call and one `//` block citing the issue —
# exempt — and pays for itself with a 311-line integration test whose every
# explanation is `//!` or `///`. So the numerator is unchanged to the line and
# only the denominator moved.
#
#   #579   +301 lines, three residuals  3182 -> 3182   2.98157831 -> 2.97319267
#
# The third move made by a change that neither added nor deleted a line of
# uncited narration. #579's is four `//` blocks — two in the engine, one in the
# metadata service, one in `delete_records_before` — and every one cites the
# issue. The +301 is what six `DeleteRecords` cases, four malformed-name cases
# and a rewritten `DescribeConfigs` suite cost in code; their explanations are
# `///` on the test functions, outside the ratio. The two `//` blocks that are
# inside a test body cite #579 too — they name the falsifiable assertion, the
# same reason #556's wrappers carry theirs.
#
#   #578   +144 lines, security disabled 3182 -> 3177  2.97319267 -> 2.96469798
#
# The first move where the numerator *fell* without a deletion. #578 makes the
# three ACL APIs answer `SECURITY_DISABLED` with no authorizer configured, and
# the five lines it loses are two uncited blocks that became rustdoc: each of
# `create_acls.rs` and `delete_acls.rs` had a `//` inside an error arm saying
# why the response carries one result per request item, and collapsing the
# three arms of each into a `refused()` helper moved that sentence onto the
# helper as `///`, where it belongs and where the ratio does not see it. The
# new narration is four `//` blocks, all citing #578. The +144 is three refusal
# cases and the authorizer harness `tests/acl.rs` now needs.
#
#   #577   +356 lines, per-record times 3177 -> 3177  2.96469798 -> 2.95488155
#
# The fourth move made by a change that neither added nor deleted a line of
# uncited narration. #577 resolves `offsetsForTimes` to the record rather than
# to the segment holding it: three new `//` blocks on the read path and three
# in the tests, each citing an issue, over two that moved with the branch they
# explain. The +356 is what the record scan, the region read it needs and three
# regression tests cost in code; their explanations are the 91 lines of `///`
# that came with them, outside the ratio.
#
#   #585     +6 lines, the fetch deadline 3177 -> 3177  2.95488155 -> 2.95471667
#
# The smallest move this number has made, and the fifth by a change that neither
# added nor deleted a line of narration. #585 gives `fetch_max_bytes.rs` a poll
# deadline that cannot bind and bounds the default-clamp case from below: six
# lines of code — a `const`, an `assert!` and its message — against 22 lines of
# `///` saying why the clock, not the clamp, was deciding what the nightly
# measured. The explanation is rustdoc precisely because it is long; as `//`
# inside the test body it would have cost the tenth of a point this ceiling does
# not have.
#
#   #588  +1074 lines, pipelined produce 3177 -> 3174  2.95471667 -> 2.92281342
#
# #588 lets one connection pipeline its idempotent produces, so a producer's
# five in-flight requests share one coalescing window instead of taking one
# each. The +1074 is the connection loop split into a reader and an ordered
# answerer, `Storage::admit` threaded through the engine and its wrappers, and
# three suites: the loop's own, the engine's failed-window hazard, and a broker
# run over a socket. The numerator fell by three: one uncited block narrated
# the `info_span!` beneath it and went, and every new `//` block cites the
# issue whose decision it records — #588 for the loop's ordering, #89 for why
# an admitted produce is never cancelled, #440 for `acks=0`. It sat at
# 2.92459089 until the loop's two "read the next request" channels became one
# `Notify`: twelve lines of code went and no narration with them, which is the
# deletion this ratio rises on. `--pipeline-depth` then added 78 lines and no
# `//` at all — its reasoning is the `///` on `TcpContext::PIPELINE_DEPTH`.
#
#   #588  +26 lines, transaction range   3174 -> 3174  2.92281342 -> 2.92208689
#
# A pipelined transaction's produced range widens at both ends, because acks
# from one window register in whatever order they are polled. The one `//`
# block it added cites #588, so the 26 lines of fix and test lower the ratio.
#
#   #588  -10 lines, every produce pipelined 3174 -> 3174  2.92208689 -> 2.92235593
#
# The follow-up drops the idempotent-only gate: a client without idempotence
# that sends a second request before the first is answered is reordered by a
# failed window whether or not the broker pipelines it. The `idempotent()`
# filter went and no `//` with it, which is the deletion this ratio rises on.
#
#   #588  +26 lines, depth up to ten     3174 -> 3174  2.92235593 -> 2,92165653
#
# `--pipeline-depth` goes to ten for a producer without idempotence that has
# more than five requests to send. The reasoning is the `///` on
# `TcpContext::MAXIMUM_PIPELINE_DEPTH`; the code is that constant, the clamp
# and a test, with no `//` added.
#
#   #593  +81 lines, empty metadata list  3174 -> 3174  2.92165653 -> 2.91947979
#
# `Metadata` answers an empty topic list from v1 with no topic, and a v0 one with
# every topic, which takes the handler knowing the version its request arrived
# at. The one `//` block it added cites #593; the reasoning is the `///` on
# `RequestApiVersion` and `resolve_topics`, and most of the lines are the
# conformance tests. It fell less than they would make it: the broker test that
# pinned `[]` to every topic lost the 51 lines asserting on that topic.
#
#   #598  +161 lines, revoke-time commit  3174 -> 3174  2.91947979 -> 2.91513593
#
# A commit one generation behind, from a member the current generation names,
# is accepted until that generation is assigned, as Kafka accepts the commit a
# consumer makes from its revoke callback. The reasoning is the `///` on
# `stale_commit_verdict`; the rest is the verdict and three tests, with no `//`
# added.
#
#   #594  +600 lines, refusal classes    3174 -> 3173  2.91513593 -> 2.90336454
#
# A compaction refusal is classified before it is logged, and only a missing
# range stays at `ERROR`. The tiling loop moved into `tiling_breaks`, which took
# its one uncited `//` with it; the reasoning is the `///` on `TilingBreak` and
# `tiling_log_start`, and most of the lines are one test per class.
#
#   #606  +118 lines, fenced view borrowed  3173 -> 3174  2.87445872 -> 2.87354241
#
# The request path reads a sub-stream's fenced view in place under the prefix
# index lock instead of cloning all of it, and the tail is a scan for the
# greatest end. The reasoning is the `///` on `with_fenced_segments` and
# `substream_tail`; the one `//` block added cites #606, and the line counted
# is a fetch-plan comment rewrapped one level deeper inside the closure. The
# ceiling falls further than this move: `main` already measured 2.87445872
# under the 2.9034 that #594 set.
#
#   #607  +380 lines, offsets read error  3174 -> 3177  2.87354241 -> 2.86844172
#
# A failed read of a group's offsets object is answered retriably rather than
# as a group with no offsets, which `auto.offset.reset` replayed whole topics
# from. The `//` blocks it added cite #607 or #6/#129; most of the lines are a
# failing object store and the two tests that drive it.
#
#   #610  +603 lines, capped regions  3177 -> 3179  2.86844172 -> 2.85991885
#
# Compaction caps a sub-stream's region at `prefix_compact_region_bytes`, so a
# fetch on a compacted prefix reads about what it serves instead of the whole
# merged region. The reasoning is the `///` on `PREFIX_COMPACT_REGION_BYTES`,
# `capped_regions`, `region_of` and `bytes_from`. The fetch-plan comment it
# touches and the test's bound cite #610; the two lines counted say why that
# test compares offset spans rather than batches, and most of the lines are the
# test that counts the store bytes a read costs.
#
#   #5470 +193 lines, vanished footers  3179 -> 3179  2.85991885 -> 2.85414160
#
# A prefix-index refresh whose footer GET 404s lists again after its own
# maximum, because a peer's merge wrote the replacement above the listing it
# took (Popsink/data-plane#5470). The one `//` block added cites the issue; the
# reasoning is the `///` on `PREFIX_INDEX_MAX_RELISTS`, and most of the lines
# are the refresh body indented into the loop and the test that races a merge
# against a cold build.
#
#   #614  +420 lines, divergent overlap  3179 -> 3179  2.85414160 -> 2.84685717
#
# A merge refuses a run in which two segments hold different batches at the
# same offsets, instead of keeping the fenced winner and retiring the other.
# The reasoning is the `///` on `refuse_divergent_run` and `first_divergence`;
# the one `//` block it adds cites #614, and the rest is code and its tests.
#
#   #616  +205 lines, merge folds below  3179 -> 3179  2.84685717 -> 2.84362309
#
# A compaction that wins a name above segments its index has not seen folds
# them in before inserting the merged segment, instead of moving the listing
# cursor past them until the reconcile. The reasoning is the `///` on
# `fold_below_won`; the test's one `//` block cites #616, and most of the lines
# are the test.
#
#   #617  +244 lines, ghost straddle  3179 -> 3179  2.84362309 -> 2.83743016
#
# A broker's ghost original straddling two of a capped merge's regions is
# dropped instead of served clipped, so `tansu_substream_overlap_clipped` is
# flat zero again outside a real overlap. The reasoning is the `///` on
# `tail_outranked` and the one `//` block added, which cites #617; nothing
# counted moved; the test's case labels are its `///`, and most of the lines
# are the helper and the two tests.
#
#   #5470 +340 lines, refreshed out of range  3179 -> 3180  2.83743016 -> 2.83346699
#
# A Fetch position outside this replica's view of the log is checked against
# a forced listing before it is answered `OFFSET_OUT_OF_RANGE`, which a
# lagging pod answered to consumers its peers had served, and librdkafka
# turned into whole-topic replays (Popsink/data-plane#5470). The reasoning is
# the `///` on `offset_stage_refreshed` and `FETCH_OUT_OF_RANGE` and the
# block above the check, which cites the issue; most of the lines are the
# check and the two-replica test.
#
#   #605  +263 lines, idle connections  3180 -> 3180  2.83346699 -> 2.82684256
#
# Accepted client sockets get TCP keepalive, and a connection with nothing owed
# and nothing read for `connections.max.idle.ms` is closed between requests. The
# reasoning is the `///` on `TcpContext::CONNECTIONS_MAX_IDLE`, `Keepalive` and
# `idle`; the two `//` blocks added cite #605, and most of the lines are the CLI
# flags and the tests.
#
#   #594  +336 lines, straddle-free runs  3180 -> 3179  2.82684256 -> 2.8205 (rebased on #605)
#
# Selection shortens a run whose offsets have a gap that segments outside it
# serve, instead of building it and learning the seam from a refusal. The
# reasoning is the `///` on `straddle_free_len` and `RunUnion`; the `//` block
# it rewords cites #594, and the one line removed was a test comment asserting
# the refusal this takes away. Most of the lines are tests.
#
#   #590  +61 lines, linger timer keeps to its window  3179 -> 3179  2.8205 -> 2.8199
#
# Each coalescing window carries a number, and its linger timer flushes the
# prefix's buffer only while it still holds that window. The `//` block added
# cites #590; most of the lines are the doc on the new field and a test.
#   #605  +49 lines, keepalive reap is expected  3179 -> 3176  2.8199 -> 2.8165 (rebased on #590)
#
# A socket reaped by keepalive ends in `TimedOut`, which now classifies as
# `Severity::Expected` beside `ConnectionReset`. The two `//` blocks on those
# arms now cite #605, which takes three uncited lines out of the count; the rest
# is two tests.
#   #612  +3328 lines, consumer protocol  3176 -> 3176  2.8165 -> 2.7585 (rebased on #605, #594, #590)
#
# The KIP-848 consumer group protocol: `ConsumerGroupHeartbeat`, the server-side
# assignors, member-epoch offset fencing and the consumer-group admin answers.
# The reasoning is the `///` on the new modules (`consumer_group`, `consumer`,
# `assignor`) and on the coordinator's new methods; every `//` block added
# cites #612, so nothing counted moved, and the ratio falls because most of the
# lines are code and tests.
#   #628  +420 lines, consumer group policy  3176 -> 3176  2.7585 -> 2.7506
#
# client_host, `--group-consumer-*` options and a shorter metadata window for
# consumer-protocol groups. The two `//` blocks added cite #628; the rest is
# code, docs and tests.
#   #625  +560 lines, pattern subscriptions  3176 -> 3176  2.7506 -> 2.7427 (stacked on #628)
#
# ConsumerGroupHeartbeat v1 and its SubscribedTopicRegex, resolved against the
# topic list, and Metadata answering a topic asked for by id. No `//` block was
# added; the reasoning is in `///`, and the rest is code and tests.
#   #627  +1100 lines, consumer liveness stamps  3176 -> 3176  2.7427 -> 2.7255 (stacked on #625)
#
# A KIP-848 member renews its liveness with an object of its own instead of
# the group document. Every `//` block added cites #627; most of the lines are
# the storage methods, their four implementations, and the tests.
#   #627  -4 lines, clippy after merge  3176 -> 3176  2.7255 -> 2.7256
#
# `useless_conversion` and `nonminimal_bool` in `consumer.rs`. The fixes fold
# four lines of code into one; nothing counted moved, so the ratio rises.
#   #626  +2700 lines, online migration  3176 -> 3176  2.7256 -> 2.6803
#
# A running classic group converts to a consumer group when its first member
# rejoins with the consumer protocol, and a consumer group serves classic
# members. Every `//` block added cites #626; the reasoning is in `///` on the
# new `migration` module, and most of the lines are it and its tests.
#   defork  -88 lines, storage_service!  3176 -> 3176  2.6795 -> 2.6809
#
# Five storage services lose the struct-and-impl scaffolding every service
# repeats to a `storage_service!` macro (Popsink/data-plane#5878). No `//` line
# was added or removed; code shrank, so the ratio rose.
#   defork  -240 lines, five more on storage_service!  3176 -> 3176  2.6809 -> 2.6829
#
# Four describe services and ListPartitionReassignments move to the macro and
# lose doc examples that repeated their `tests/` file line for line. Again no
# `//` line moved; only code went.
#   defork  -190 lines, three more on storage_service!  3176 -> 3176  2.6829 -> 2.6843
#
# FindCoordinator, InitProducerId and ListGroups move to the macro and drop
# doc examples their `tests/` files already hold. ListGroups keeps its two
# cited `//` blocks; none was added or removed.
#   defork  -34 lines, the ACL services on storage_service!  3176 -> 3176  2.6843 -> 2.6850
#
# CreateAcls and DescribeAcls swap their scaffolding for the macro. Their
# cited `//` blocks (#363, #578) stay as they were.
#   defork  -125 lines, shared test setup  3176 -> 3176  2.6850 -> 2.6881
#
# `kodansu-storage/tests/common` gains `storage`, `serve` and `topic`, and four
# tests drop the container builder and the `MapStateLayer` wrapping they each
# spelled out. Their cited `//` blocks stay; none was added or removed.
#   defork  -121 lines, six tests merged into fresh_store  3178 -> 3178  2.6880 -> 2.6909
#
# Six one-test files become one, `tests/fresh_store.rs`, and drop the container
# builder and the `MapStateLayer` wrapping for `storage` and `serve`; `common`
# names the node id, host and port they assert against. Their `//` blocks move
# unchanged.
#   defork  -83 lines, Metadata and telemetry tests on the shared setup  3178 -> 3178  2.6908 -> 2.6927
#
# `tests/metadata.rs` and `tests/get_telemetry_subscriptions.rs` drop their
# container builders for `storage`, `serve` and a new `topic_partitioned`.
# Their cited `//` lines stay as they were.
#   defork  -128 lines, the Fetch tests on the shared setup  3178 -> 3178  2.6926 -> 2.6957
#
# `tests/fetch.rs` drops two container builders for `storage`, `serve` and
# `topic`, and the module left from a doc example whose two assertions
# `produce.rs` and `a_fetch_at_zero_on_an_empty_log_is_in_range` already make.
# The `//` block in `fetch_at` moves unchanged.
#   defork  -39 lines, IncrementalAlterConfigs tests on the shared setup  3178 -> 3178  2.6956 -> 2.6966
#
# `tests/incremental_alter_configs.rs` drops its container builder and three
# `MapStateLayer` wrappings for `storage`, `serve` and `topic_partitioned`, and
# gains a `Delete` test on the same helpers. Its one `//` block stays.
#   defork  -76 lines, the topic lifecycle test on the shared setup  3178 -> 3172  2.6965 -> 2.6933
#
# `tests/topic_lifecycle.rs` drops its container builder and three
# `MapStateLayer` wrappings for `storage` and `serve`, and with them the six
# uncited `//` lines that narrated each step ("metadata via topic uuid"); the
# helpers `create`, `described` and `delete` are named for what they ask. The
# ceiling comes down.
#   defork  -79 lines, the DeleteTopics tests on the shared setup  3172 -> 3172  2.6932 -> 2.6952
#
# `tests/delete_topics.rs` drops three container builders and their
# `MapStateLayer` wrappings for `storage` and `serve`, and the two copies of
# the CreateTopics call and its seven assertions for `create` and
# `assert_created`. No `//` line was added or removed.
#   defork  -318 lines, the ListOffsets tests on the shared setup  3172 -> 3169  2.6951 -> 2.7000
#
# `tests/list_offsets.rs` wrote out its container builder, CreateTopics,
# Produce and ListOffsets calls once per test, five times over. They become
# `populate`, `produce`, `offsets`, `ask` and `assert_own_offsets`, and the
# two wide-assignment tests share one body. The three-line `//` note on
# `records_in` becomes its doc comment; every other `//` block moves
# unchanged.
#   defork  -141 lines, the CreateTopics tests on the shared setup  3169 -> 3169  2.6999 -> 2.7032
#
# `tests/create_topics.rs` built a container and wrote out a CreateTopics
# request in each of its three first tests, and again in the #443 module. One
# `create` serves all of them, with `outcome`, `shape`, `exists` and
# `described` beside it. No `//` line was added or removed.
#   defork  -676 lines, the Produce tests on the shared setup  3169 -> 3169  2.7031 -> 2.7189
#
# `tests/produce.rs` spelled out a container builder, an InitProducerId call,
# a Produce request and the whole expected response in every test, and four
# ListOffsets requests in one. They become `produce`, `only`, `init_producer`,
# `offset_at`, `batch_of` and `sequenced`, and the module left from a doc
# example goes. Every `//` block moves unchanged.
#   defork  -144 lines, the group services on group_service!  3169 -> 3169  2.7188 -> 2.7223
#
# The seven classic and KIP-848 group services each spelled out their struct,
# `ApiKey`, `Service` impl, response frame and `Error::Api` fallback. A
# `group_service!` macro and `respond`/`answered` in `group/handler.rs` carry
# them once. The fallback's cited #300 block, repeated five times, becomes
# `answered`'s doc comment; no uncited `//` line was added or removed.
#   defork  -1119 lines, the dynostore latency tests on ThrottledStore  3169 -> 3168  2.7222 -> 2.7478
#
# `dynostore/tests/latency.rs` carried its own latency-introducing
# `ObjectStore` and spelled out CreateTopics, seven Produce calls, a Fetch
# and seven per-batch checks in each of nine tests. `object_store`'s
# `ThrottledStore` delays the same calls, and `engine`, `produce_all`,
# `fetch` and `assert_took` carry the rest. The cited #428 note went with the
# wrapper it described; one uncited line became a test's doc comment.
#   defork  -1015 lines, the transaction tests on a shared partition  3168 -> 3126  2.7477 -> 2.7365
#
# `tests/txn.rs` spelled out a broker, a topic, InitProducerId,
# AddPartitionsToTxn, six Produce calls and a dozen ListOffsets checks in each
# of six tests. A `Partition` fixture with `begin`, `end`, `latest`,
# `commit_offset` and `fetch` carries them. The uncited narration (`// commit
# transaction 1`, `// end txn marker is now present`) goes, two of its
# explanations becoming assertion messages, and the cited #555 allow goes
# with the length that needed it.
#   defork  -585 lines, the consumer group simulations on shared members  3126 -> 3097  2.7364 -> 2.7257
#
# `tests/new_cg.rs` spelled out a storage container, a route, a four-layer
# member and a JoinGroup/SyncGroup/Heartbeat exchange in every test, with the
# step narrated (`// c0: sync`) above each. `coordinator`, `member`,
# `first_join`, `lead_alone`, `Script` and `settled` carry them. The cited
# #195 stability notes and the KIP-394 interleave notes move unchanged; the
# narration goes.
#   defork  -838 lines, the SASL tests on the memory engine  3097 -> 3095  2.7256 -> 2.7443
#
# `tests/auth.rs` carried a 480-line `Storage` stub, every method but one
# `unimplemented!()`, and spelled out a SaslHandshake/SaslAuthenticate loop
# and hard-coded SCRAM key bytes in each test. The tests now store derived
# credentials in a `memory://` engine and share a `Connection`. The ceiling
# rises because the code went: two uncited lines left with it, and the cited
# #551 note left with the stub it described.
#   defork  -53 lines, the latency and DescribeCluster tests rewritten  3095 -> 3091  2.7443 -> 2.7420
#
# `tests/cg_latency.rs` and `tests/describe_cluster.rs` are rewritten on
# `common::storage_container` and flat `use` lines. The uncited note above the
# `LatencyIntroducingStorage` wrapper becomes a shorter one citing #111, and
# the DescribeCluster `matches!` becomes one assertion per field.
#   defork  -38 lines, the group consumer example rewritten  3091 -> 3091  2.7420 -> 2.7429
#
# `kodansu-client/examples/group_consumer.rs` builds its subscriber, requests
# and layers in short `let` steps, and `--heartbeat-interval` parses with
# `humantime::parse_duration` directly. The ceiling rises because only code
# went: the comment count did not move.
#   defork  -315 lines, the sans-io message metadata tests in one binary  3091 -> 3091  2.7429 -> 2.7480
#
# Six `kodansu-sans-io` test binaries each checked one message in
# `MESSAGE_META`, through the same lookup and `.map(..).unwrap()` chains.
# `tests/message_meta.rs` holds the six tests over `message`, `field`,
# `structure_names` and `sequence_of`. The ceiling rises because only code
# went: the comment count did not move.
#   defork  -144 lines, the request examples on a shared module  3091 -> 3091  2.7480 -> 2.7519
#
# `kodansu-client`'s metadata, create_topic, produce, fetch and list_offsets
# examples each set up the same subscriber and client and built the same
# `Metadata` request. `examples/common/mod.rs` holds those, and each example
# builds its request in short `let` steps. The ceiling rises because only
# code went: the comment count did not move.
#   defork  -54 lines, the kodansu-service round-trip tests on shared fixtures  3091 -> 3091  2.7519 -> 2.7533
#
# `tests/ch.rs` and `tests/tcp.rs` each built the same `Metadata` request
# frame and canned response inline. `tests/common/mod.rs` holds them,
# with the error type's `From` impls generated by one macro. The cited
# `Classify` note moves unchanged. The ceiling rises because only code went:
# the comment count did not move.
#   defork  -138 lines, the sans-io version and documented-usage tests rewritten  3091 -> 3091  2.7533 -> 2.7564
#
# `tests/version.rs` destructured each decoded response field by field; it
# now round-trips through one helper and compares the whole body with the
# fields the version predates cleared. `tests/doctest.rs` holds its fetch
# response as hex and builds its records and batches in short `let` steps.
# The ceiling rises because only code went: the comment count did not move.
#   defork  -60 lines, the static member tests on shared helpers  3091 -> 3087  2.7565 -> 2.7542
#
# `tests/cg_static.rs` spelled out the broker registration, the protocols
# and a ten-argument JoinGroup in both tests, with the step narrated
# (`// join static group without a member id`) above each. `registered`,
# `join_static` and `assert_leads_alone` carry them, and the narration goes.
#   defork  -242 lines, the FetchResponse metadata checks into `message_meta`  3087 -> 3087  2.7542 -> 2.7590
#
# `kodansu-sans-io/tests/fetch_response.rs` looked `FetchResponse` up in
# `MESSAGE_META` again in each of thirteen tests to check one field's
# versions and whether its parent requires it. It becomes one table-driven
# test in `tests/message_meta.rs`. The ceiling rises because only code went:
# the comment count did not move.
#   defork  -264 lines, the sans-io malformed-input tests as tables  3087 -> 3036  2.7590 -> 2.7191
#
# `kodansu-sans-io/tests/gap6.rs` was twenty-five one-assertion tests under
# `// ====` section banners, each byte annotated with a narrating comment.
# The same inputs are now four table-driven tests whose case labels say what
# each input is, and the banners and narration go.
#   defork  -132 lines, the sans-io round-trip properties on shared helpers  3036 -> 3005  2.7191 -> 2.6942
#
# `kodansu-sans-io/tests/proptest.rs` checked each varint's round trip, zigzag
# identity and reported size in separate properties under `// ----`
# banners, and compared the batches field by field. The properties now share
# `through_codec` and `through_serde`, keep their strategies and case counts,
# and the banners and a commented-out assertion go.
#   defork  -135 lines, the topic storage tests on shared helpers  3005 -> 3004  2.6942 -> 2.6959
#
# `kodansu-broker/tests/topic.rs` registered a broker, built a topic and
# checked every partition of a description inline in each of five tests.
# `registered`, `topic`, `create` and `assert_described` carry them, and a
# commented-out assertion goes. The ceiling rises because code went faster
# than comments: one line of each kind for every hundred and thirty-five.
#   defork  -179 lines, the DescribeConfigs tests on a topic fixture  3004 -> 3004  2.6959 -> 2.6998
#
# `kodansu-broker/tests/describe_configs.rs` spelled out three
# `IncrementalAlterConfigs` and four `DescribeConfigs` requests in full. A
# `Topic` fixture with `described` and `alter_policy` carries them, and the
# cited #225 notes move unchanged. The ceiling rises because only code went:
# the comment count did not move.
#   defork  -167 lines, the fetch tests on shared helpers  3004 -> 3004  2.6998 -> 2.7034
#
# `kodansu-broker/tests/fetch.rs` created a topic, listed its latest offset,
# built a fetch and summed the fetched records inline in both tests.
# `a_partition`, `latest`, `fetched`, `batches` and `records` carry them, and
# the cited #552 note moves unchanged. The ceiling rises because only code
# went: the comment count did not move.
#   defork  -195 lines, the committed-offset tests on shared helpers  3004 -> 3004  2.7034 -> 2.7071
#
# `kodansu-broker/tests/cg.rs` registered a broker, created a topic,
# committed and fetched an offset inline in each of seven tests.
# `registered`, `a_partition`, `commit`, `fetched` and `deleted_alone` carry
# them. The ceiling rises because only code went: the comment count did not
# move.
#   defork  -307 lines, the metadata tests on a cluster fixture  3004 -> 3004  2.7071 -> 2.7134
#
# `kodansu-broker/tests/metadata.rs` registered a broker, created a topic and
# checked the broker and every partition inline in each of six tests. A
# `Cluster` fixture with `created`, `metadata` and `assert_found`, and
# `assert_unknown`, carry them; the cited #593 note moves, naming the renamed
# test. The ceiling rises because only code went: the comment count did not
# move.
#   defork  -208 lines, the dynamic member tests on a group fixture  3004 -> 2964  2.7134 -> 2.6819
#
# `tests/cg_dynamic.rs` spelled out every JoinGroup, SyncGroup, Heartbeat and
# LeaveGroup of a rebalance in full, each under a narrating `// 2nd member
# joins` comment. A `Group` fixture carries the exchanges, the narration goes,
# and so does the cited #555 `cognitive_complexity` allow the script length
# needed. The cited #195 session-timeout note moves unchanged.
#   defork  -75 lines, the compact/delete policy helpers rewritten  2964 -> 2964  2.6819 -> 2.6835
#
# `kodansu-broker/tests/policy_compact_delete.rs` keeps its cases and their
# notes; its broker stack, topic creation and the Produce, ListOffsets and
# Fetch requests behind `produce_keyed`, `list_offset` and `fetched` are
# rebuilt in short `let` steps. The ceiling rises because only code went:
# the comment count did not move.
#   defork  -389 lines, the produce/fetch tests on shared helpers  2964 -> 2954  2.6835 -> 2.6827
#
# `kodansu-broker/tests/produce_fetch.rs` spelled out an idempotent produce
# loop and, twice over, a transactional one with its AddPartitionsToTxn,
# commit and end marker, plus the same fetch and comparison, under
# narrating comments. `a_partition`, `committed_transactions`, `fetched`,
# `placed` and `assert_as_produced` carry them, and the narration goes.
#   defork  -453 lines, the ListOffsets tests on shared helpers  2954 -> 2954  2.6827 -> 2.6922
#
# `kodansu-broker/tests/list_offsets.rs` spelled out eight ListOffsets and
# three Produce requests in full in one 500-line body, with the cited #444
# note repeated three times. `listed`, `produced`, `listed_on` and the
# assertions carry them; the #444 note stays once and the #177 notes move
# unchanged, and the cited #555 allow the body's length needed goes. The
# ceiling rises because code went faster than the comments that counted.
#   defork  -94 lines, the broker test helpers rewritten  2954 -> 2951  2.6922 -> 2.6921
#
# `kodansu-broker/tests/common/mod.rs` keeps every helper the test binaries
# call, with the same arguments; the bodies are rebuilt in short `let`
# steps, the unused `offset_fetch` goes, and `JoinResponse` becomes a
# `Joined` struct whose two users, `cg_dynamic` and `cg_static`, follow.
# A commented-out `debug!` and a narrating comment go.
#   defork  -194 lines, the sans-io API tests as round trips  2951 -> 2931  2.6921 -> 2.6777
#
# `kodansu-sans-io/tests/api.rs` spelled out every wire value of every enum as
# a named constant and its own assertion, under narrating comments
# (`// compression round-trip`). One `round_trip` helper takes the values,
# eleven tests take the nineteen, and the narration goes.
#   defork  -347 lines, the sans-io consumer tests on shared helpers  2931 -> 2926  2.6777 -> 2.6800
#
# `kodansu-sans-io/tests/consumer.rs` repeated the same decode, assert and
# re-encode body around each wire fixture, and the same builder and
# JoinGroupResponse around each `GroupConsumer` step. The fixtures are hex
# constants of the same bytes, `assert_subscribed`, `assert_assigned`,
# `joined`, `members` and `handed_to` carry the rest, and a narrating comment
# becomes a test's doc. The ceiling rises because code went faster than the
# comments that counted.
#   defork  -223 lines, the decode bench over hex fixtures  2926 -> 2926  2.6800 -> 2.6856
#
# `kodansu-sans-io/benches/decode_bench.rs` wrote each of its three captured
# request frames as a decimal byte table inside its own bench function. The
# frames are hex constants of the same bytes, benched by name from one
# table, and the cited #555 `too_many_lines` allow the tables needed goes.
# The ceiling rises because only code went: the comment count did not move.
#   defork  -19 lines, the dynostore test helpers rewritten  2926 -> 2926  2.6856 -> 2.6861
#
# `kodansu-storage/src/dynostore/tests.rs` keeps every helper its test
# modules share; `init_tracing` is rebuilt in short `let` steps, and its two
# own tests, a `BTreeMap::range` check and a serde widening check, are
# rewritten to assert the same. The ceiling rises because only code went:
# the comment count did not move.
#   defork  -6 lines, the storage test helpers rewritten  2926 -> 2926  2.6861 -> 2.6865
#
# `kodansu-storage/tests/common/mod.rs` keeps its store, cluster and topic
# helpers and their cited #357 docs; the error type is a `Failure` enum
# behind the `Error` alias every test names, its `Message` variant is
# `Failed` in the three tests that raise it, its `Arc` conversions come from
# one macro, and `init_tracing` is rebuilt in short `let` steps. The ceiling
# rises because only code went: the comment count did not move.
#   defork  -1367 lines, the snappy captures as hex behind one assertion  2926 -> 2926  2.6865 -> 2.7202
#
# `kodansu-sans-io/tests/snappy.rs` wrote its three produce captures as decimal
# byte tables, each followed by the same twenty lines of assertions. They are
# hex constants of the same bytes behind `assert_one_record_of`, the 1 000
# record case stays ignored, now saying why, and the cited #553 file-level
# `too_many_lines` allow goes with the tables. The ceiling rises because only
# code went: the comment count did not move.
#   defork  -30 lines, two storage handlers' bodies rewritten  2926 -> 2923  2.7202 -> 2.7177
#
# `ConsumerGroupDescribe` and `GetTelemetrySubscriptions` keep their
# declarations, which the de-fork count still holds against them; their
# imports, docs, doctests and bodies are rewritten. The comment beside the
# empty `requested_metrics` now cites #410, which exempts it.
#   defork  -13 lines, the delete handlers' bodies rewritten  2923 -> 2923  2.7177 -> 2.7183
#
# `DeleteTopics` and `DeleteGroups` keep their declarations too. The
# `DeleteGroups` unit test no longer opens a per-thread log file: it asserted
# nothing about tracing, and its doctest twin never had one. Only code went.
#   defork  +7 lines, the metadata and SCRAM handlers' bodies rewritten  2923 -> 2923  2.7183 -> 2.7178
#
# `Metadata` and `AlterUserScramCredentials` keep their declarations. The SCRAM
# service had no test of its own; one now upserts a credential, reads the
# derived keys back against `derive_keys`, and deletes it — and passes against
# the body it replaces. Code grew, so the ceiling comes down.
#   defork  -14 lines, the create_topics handler body rewritten  2923 -> 2923  2.7178 -> 2.7185
#
# `CreateTopics` keeps its declarations; the three outcomes now share one
# `result_for` builder, and the comments are kept word for word. Only code went.
#   defork  -23 lines, the list_offsets handler body rewritten  2923 -> 2923  2.7185 -> 2.7189
#
# `ListOffsets` keeps its declarations. The #444 comment, cited and so exempt,
# is reflowed from a 30-line column at the bottom of a builder chain to seven
# lines at full width. Only code went.
#   defork  -70 lines, the incremental_alter_configs handler body rewritten  2923 -> 2923  2.7189 -> 2.7188
#
# `IncrementalAlterConfigs` keeps its declarations. Most of what went is its
# doctest, whose two identical `DescribeConfigs` requests are now one closure.
# The measured ratio came down, so the ceiling follows it.
#   defork  -36 lines, the broker's auth and coordinator routes rewritten  2923 -> 2923  2.7188 -> 2.7207
#
# Each route function keeps its signature, which is most of what the de-fork
# count still holds against the two files; the seven coordinator bodies are now
# one `coordinated!` macro, and `services` calls them in the same order instead
# of folding over an array of function pointers. Only code went.
#   defork  -17 lines, the SASL handshake and authenticate bodies rewritten  2923 -> 2920  2.7207 -> 2.7185
#
# `SaslHandshake` and `SaslAuthenticate` keep their declarations. The KIP-368
# comment beside the handshake's fresh-server reset was upstream's, and is
# reworded in five lines instead of eight; it still cites only a KIP, so it
# still counts. Three comment lines went, so the ceiling comes down.
#   defork  -43 lines, the tansu-topic subcommands rewritten  2920 -> 2920  2.7185 -> 2.7196
#
# `create`, `delete` and `list` keep their declarations. Each built the same
# client the same way, and `create` and `delete` checked their one result the
# same way; both now live once in `lib.rs`. Only code went.
#   defork  +3 lines, the record header bodies rewritten  2920 -> 2920  2.7196 -> 2.7198
#
# `record::Header` and its `Builder` keep their declarations; the bodies are
# rewritten with `?` in place of `and_then` chains. No comment moved, but the
# measured ratio rose by a hair past the old ceiling, so the ceiling follows.
#   defork  +4 lines, the user subcommand bodies rewritten  2920 -> 2917  2.7198 -> 2.7178
#
# `tansu user` keeps its declarations, and every `///` on the clap enum stays
# word for word, because those lines are the `--help` text. Three bare `//`
# labels on its fields (`// Iterations`, `// Mode` twice) went: they said what
# the next line said. The two PBKDF2 vectors are hex now, so the ceiling comes
# down.
#   defork  -31 lines, the broker subcommand bodies rewritten  2917 -> 2917  2.7178 -> 2.7181
#
# `tansu broker` keeps its declarations and every `///` on its clap struct.
# The startup banner was diffed against the previous binary, plain and under
# `FORCE_COLOR`, and is byte for byte the same. Only code went.
#   defork  +6 lines, the topic subcommand bodies rewritten  2917 -> 2917  2.7181 -> 2.7180
#
# `tansu topic` keeps its declarations and its clap help text. `parse_key_val`
# splits with `split_once`, which is the first `=` that `find` found, and keeps
# its error message word for word. Code grew, so the ceiling comes down.
#   defork  -17 lines, otel setup, assignor topitions and resource patterns rewritten  2917 -> 2913  2.7180 -> 2.7148
#
# Four files keep their declarations. `otel/tracing.rs` carried four lines of
# commented-out OpenTelemetry layer wiring from upstream — code, not comment,
# that nothing had compiled since the fork. They went, so the ceiling comes
# down.
#   defork  -7 lines, the ACL enum conversions rewritten  2913 -> 2913  2.7148 -> 2.7143
#
# `acl::{Permission, Operation, Resource}` keep their variants and
# discriminants; `From<i8>` looks the value up among them instead of a guard
# per variant, and a new test in `tests/api.rs` pins every wire value from -2
# to 19 — against the old body as well as the new. The test's lines are code,
# so the ceiling comes down.
#   defork  -36 lines, the uniform assignor rewritten  2913 -> 2911  2.7143 -> 2.7138
#
# `UniformAssignor` keeps its declaration and its one-line delegation to the
# round-robin assignor. Its two tests assert the same assignments through
# shared helpers; their `// mirrors RoundRobinAssignor::…` labels became the
# tests' doc comments. Two comment lines went, so the ceiling comes down.
#   defork  -10 lines, the frame router and ApiVersions service rewritten  2911 -> 2911  2.7138 -> 2.7141
#
# `kodansu-service`'s `api.rs` keeps its declarations and the #322 record-format
# floor with its tests. The `ApiVersions` answer is assembled in `let` steps
# from the same messages and the same floor; routing and duplicate-route
# refusal are unchanged. Only code went.
#   defork  -0 lines, the consumer group service rewritten  2911 -> 2910  2.7141 -> 2.7140
#
# `kodansu-service`'s `ConsumerGroupLayer`/`ConsumerGroupService` keep their
# declarations. One uncited comment went — `// 1/3 of session timeout,
# otherwise 3 seconds`, which said what the next line says — so the ceiling
# comes down.
#   defork  -15 lines, the stream layers' small bodies rewritten  2910 -> 2910  2.7140 -> 2.7144
#
# `kodansu-service`'s `stream.rs` is the TCP path, so only its small bodies moved:
# the imports, the `Debug` impls, the `layer` constructors, two setters,
# `elapsed_millis`, the metric attributes and `BytesService::serve`. The accept
# loop and the frame reading and writing are untouched. Only code went.
#   defork  -56 lines, the null engine's bodies rewritten  2910 -> 2910  2.7144 -> 2.7159
#
# `null.rs` keeps its declarations and every method signature. Four copies of
# the `FeatureNotEnabled` answer became one `undefined`; the host, port and
# replica lists `brokers`, `metadata` and `describe_topic_partitions` built
# twice over became two helpers. Every rewritten method's `Debug` output was
# diffed against the previous body before and after, and is identical. Only
# code went.
#   defork  -232 lines, the kodansu-service route tests rewritten  2910 -> 2910  2.7159 -> 2.7211
#
# `kodansu-service/tests/route.rs` is rewritten whole and leaves `inherited`. Its
# seven tests built the same router and the same client stack seven times;
# five tests on shared helpers keep every assertion. Only code went, a lot of
# it, so the ceiling rises.
#   defork  -13 lines, the range assignor rewritten  2910 -> 2896  2.7211 -> 2.7124
#
# `RangeAssignor` keeps its declaration and `assign` signature; the body is
# loops in place of iterator chains, with the same order and the same logs.
# Its four tests keep their assignments on shared helpers, and the fourteen
# `//` lines narrating them — the arithmetic of each case — became the tests'
# doc comments. The new tests pass against the old body too. Fourteen comment
# lines went, so the ceiling comes down.
#   defork  -299 lines, the round robin and cooperative sticky assignors rewritten  2896 -> 2874  2.7124 -> 2.6990
#
# `RoundRobinAssignor` and `CooperativeStickyAssignor` keep their declarations
# and `assign` signatures. The round robin deals with a turn counter that still
# advances past a member not subscribed to the topic, as before; the cooperative
# sticky one still delegates to it, and its KIP-429 TODO moved into the
# struct's doc comment. Their tests keep every assignment on shared helpers,
# with the narrating `//` lines turned into doc comments, and the new round
# robin tests pass against the old body too. Twenty-two comment lines went, so
# the ceiling comes down.
#   defork  -83 lines, the GCS put rate limiter rewritten  2874 -> 2869  2.6990 -> 2.6961
#
# `gcs/limit.rs` keeps every declaration and `ObjectStore` signature, and every
# doc comment. The bodies are rewritten with the same spans, the same fields and
# the same events: `rate_limited_ms` at `debug`, `no_rate_limit` at `warn`. The
# delegating methods go through one `inner()` accessor. The two tests keep their
# timings on shared helpers, the one named `test` now says what it checks, and
# five narrating `//` lines became the first test's doc comment. Both pass
# against the old body too. Five comment lines went, so the ceiling comes down.
#   defork  -51 lines, the model's JSON field readers rewritten  2869 -> 2866  2.6961 -> 2.6945
#
# `kodansu-model/src/wv.rs` keeps `Wv`, the `As` and `AsOption` traits and every
# impl and signature. The bodies read through one `field` accessor, and the
# narrowing reads through one `narrowed` helper, with the same errors:
# `Message(name)` for a field that is absent or of the wrong type, `TryFromInt`
# for one that does not fit. `kodansu-sans-io`'s generated code is byte-for-byte
# the same before and after. The tests build their JSON with `json!` and keep
# every expectation, and they pass against the old body too. The `//` above
# `Wv` became its doc comment and two commented-out test cases went: three
# comment lines, so the ceiling comes down.
#   defork  -12 lines, the tagged field serializer rewritten  2866 -> 2866  2.6945 -> 2.6950
#
# `primitive/tagged/ser.rs` keeps `Encoder`, every `Serializer` and
# `Serialize*` impl, signature and `where` clause. The bodies write through
# one `put` and one `length` helper, refuse through `refused` and open
# compounds through `opened`, with the same bytes, the same `UnexpectedType`
# messages and the same spans. Its tests, and the golden wire fixtures, pass
# unchanged. Only code went, so the ceiling rises.
#   defork  -64 lines, the tagged field deserializer rewritten  2866 -> 2866  2.6950 -> 2.6963
#
# `primitive/tagged/de.rs` keeps `Decoder`, `Seq`, `Struct`, every
# `Deserializer` and `SeqAccess` impl and signature. The bodies read through
# `read`, `length` and `payload` helpers and log through `traced`, with the same
# bytes, the same varint overflow checks, the same size limit, the same
# `UnexpectedType` messages and the same `debug` lines. Its tests, and the
# golden wire fixtures, pass unchanged. Only code went, so the ceiling rises.
#   defork  -146 lines, the tag buffer rewritten  2866 -> 2866  2.6963 -> 2.6988
#
# `primitive/tagged.rs` keeps `TagField`, `TagBuffer`, `TagBufferBuilder` and
# every impl and signature. The bodies read through `required`, bound through
# `bounded` and map length errors through `too_big`, with the same bytes, the
# same 128 bound on both the field count and a field's length, the same error
# messages and the same `debug` fields. Its seven payload tests became four on
# one helper with every byte kept, the `ApiVersions` fixture is built from the
# feature it carries, and the new tests pass against the old body too. Only
# code went, so the ceiling rises.
#   defork  -81 lines, the record codecs rewritten  2866 -> 2866  2.6988 -> 2.7006
#
# `record/codec.rs` keeps `Octets`, `VarIntSequence`, `Sequence` and every
# impl and signature. The visitors read through `required` and `elements`,
# with the same `length` and `item` errors and the same `debug` lines.
# `Octets::serialize` still writes the data and ends the struct even when the
# length failed, returning the first error, as the eager `.and(...)` chain
# did; `decode` still casts a varint length with `as usize`. The five tests
# became three on one `round_trip` helper with every size kept, and they pass
# against the old body too. Only code went, so the ceiling rises.
#   defork  -92 lines, the varints rewritten  2866 -> 2834  2.7006 -> 2.6720
#
# `primitive/varint.rs` keeps `VarInt`, `LongVarInt`, `UnsignedVarInt` and
# every impl and signature. Encoding goes through one `groups` iterator, the
# same 7-bit groups least significant first; `Decode` and the unsigned visitor
# gather through `checked_u32`/`checked_u64` with the same `Overflow` and
# `overflow` errors, and the signed visitors through `unchecked_u32`/
# `unchecked_u64`, the plain arithmetic they always had. The `debug` lines say
# the same. The four tests and the commented-out ones became five covering
# every type's wire bytes, sizes and the overflow, passing against the old
# body too. The commented-out tests went, so the ceiling falls.
#   defork  -33 lines, the consumer protocol codecs rewritten  2834 -> 2834  2.6720 -> 2.6725
#
# `consumer/codec.rs` keeps every struct, enum, impl and signature. The
# visitors read through `required` and `octets`, the serializers write a length
# and its bytes through `written`, and the conversions destructure rather than
# reach into fields, with the same version mapping, the same 1024 and 4096
# bounds, the same error messages and the same `debug` lines. A new test pins
# a v3 subscription's wire bytes and passes against the old body too. Only
# code went, so the ceiling rises.
#   defork  -149 lines, the service crate root rewritten  2834 -> 2834  2.6725 -> 2.6724
#
# `kodansu-service/src/lib.rs` keeps `Error`, `Severity`, `Classify`, the
# latency layer and service, and every impl and signature. The crate docs'
# four doctests became one that routes, stacks and serves both requests, with
# the same assertions; `host_port` resolves the same first IPv4 address and
# records the same histogram; the metrics are built through `counter` and
# `histogram` with the same names, units, descriptions and buckets. Docs and
# code went, and the ratio barely moved, so the ceiling falls with it.
#   defork  -27 lines, the auth crate root rewritten  2834 -> 2834  2.6724 -> 2.6731
#
# `kodansu-auth/src/lib.rs` keeps `Error`, `Authentication`, `Stage`,
# `AuthError`, `Success`, `Justification`, `Callback` and every impl and
# signature. `check` returns early instead of chaining, with the same
# `MissingProperty`, `Bad` and `UnknownMechanism` answers, the PLAIN password
# still checked ahead of the authentication id, and the same `debug` fields;
# `callback` looks up the same SCRAM credential and satisfies the same stored
# password. Only code went, so the ceiling rises.
#
#   defork  -78 lines, the object-store metering decorator rewritten  2834 -> 2834  2.6731 -> 2.6752
#
# `kodansu-storage/src/dynostore/metron.rs` keeps `Metron`, its fields, and
# every impl and signature. The five metered requests share `observe`, which
# records the same latency on success and counts the same failure on error,
# with the same `reason`, `class`, `method`, `cluster` and `prefix` labels in
# the same order. `object_store_error_name` answers the same names. No comment
# changed, only code went, so the ceiling rises.
#
#   defork  +12 lines, the frame layers rewritten  2834 -> 2819  2.6752 -> 2.6611
#
# `kodansu-service/src/frame.rs` keeps every layer and service, their fields,
# and every impl and signature. The v0 SASL handshake's three states move into
# `handshake_v0`, `begin_handshake_v0` and `end_handshake_v0`, and its framing
# into `opaque_token` and `length_prefixed`, with the same bytes, the same
# `NotAuthenticated` refusal and the same metrics. The fifteen body comments
# that paraphrased the protocol guide became those helpers' doc comments,
# so the ratio falls and the ceiling follows it down.
#
#   defork  -73 lines, the client crate root rewritten  2819 -> 2817  2.6611 -> 2.6611
#
# `kodansu-client/src/lib.rs` keeps `Error`, `Connection`, `ConnectionManager`,
# `Builder`, every layer and service, their fields, and every impl and
# signature. The two connection services share `checkout`, which times the
# same pool wait, and the metric statics share `millis`, `counter` and `gauge`,
# with the same names, units and descriptions. `bootstrap` negotiates the same
# versions, and a connection is still discarded on recycle while dirty. The
# two-line comment inside `bootstrap` became part of its doc comment, and the
# ratio stays under the ceiling the frame rewrite set.
#
#   defork  -4 lines, the broker crate root and coordinator shells rewritten  2817 -> 2817  2.6611 -> 2.6612
#
# `kodansu-broker`'s `lib.rs`, `service.rs`, `coordinator.rs` and
# `coordinator/group.rs` keep every type, trait, impl and signature. The
# `From` impls wrap the same `Arc`s, `CancelKind` gives the same patience,
# `TracingFormat` parses the same two names, and `services` builds the same
# route and the same layer stack in the same order. Only code went, so the
# ceiling rises.
#
#   defork  -229 lines, the broker's storage routes on one macro  2817 -> 2817  2.6612 -> 2.6670
#
# `kodansu-broker/src/service/storage.rs` keeps all 29 route functions and their
# signatures, `Acks` and the #440/#588 reasoning on it. Each route spelled out
# the same map-error, map-state and frame-request layers around its service;
# `storage_route!` spells them once and expands to the same stack, under the
# same API key, with the same error conversion. `services` registers the same
# routes in the same order. Only code went, so the ceiling rises.
#
#   defork  -40 lines, the broker's run loop and builder rewritten  2817 -> 2817  2.6670 -> 2.6680
#
# `kodansu-broker/src/broker.rs` keeps `Broker`, `Builder`, their fields and every
# impl and signature, and every comment that cites an issue. The six typestate
# setters share `retyped`, which moves the other fields across unchanged; the
# plain setters assign one field. `main` waits on the same signals with the
# same patience, `listen` binds, ticks, spawns and drains the same way, and
# `bind` resolves the same address. Only code went, so the ceiling rises.
#
#   defork  -62 lines, the group coordinator's offset paths rewritten  2817 -> 2817  2.6680 -> 2.6696
#
# `kodansu-broker/src/coordinator/group/administrator.rs` keeps `Controller`,
# every impl and signature, and every cited comment (the #445 metadata notes
# are reworded, still cited). `fetch_offset` and `commit_offset` answer with
# the same topics in name order and the same partitions in storage order,
# through `requested_topitions` and `topic_names`; `counted` records the same
# request counter; the join and sync debug lines decode the same protocols
# and assignments, still only when debug is on. Only code went, so the ceiling
# rises.
#
#   defork  +3 lines, the model's error type rewritten  2817 -> 2817  2.6696 -> 2.6696
#
# `kodansu-model/src/error.rs` keeps `Error`, every variant and every impl and
# signature. The `From` impls wrap the same values, `custom` formats the same
# message, and `Display` writes a `Message` as itself and anything else as its
# `Debug`, as before. Three lines more code lowers the ratio a hair, under
# the ceiling #734 set, so the ceiling stays.
#
#   defork  -74 lines, the model's parser and metadata rewritten  2817 -> 2814  2.6696 -> 2.6686
#
# `kodansu-model/src/lib.rs` keeps every type, field, impl and signature; the
# generated `kodansu-sans-io` code is byte-identical before and after (diffed in
# `OUT_DIR`). The parsers share `parsed_all`, the `ToTokens` impls share
# `expression`, and the kind predicates read the kind through `name` and
# `kind_of_sequence`. The three edition labels inside the reserved-word list
# went with the list's layout, so the ratio falls and the ceiling follows it.
#
#   defork  -68 lines, the protocol code generator rewritten  2817 -> 2817  2.6686 -> 2.6703
#
# `kodansu-sans-io/build.rs` keeps every function signature and every `quote!`
# template, which is the generated code itself; the generated `generate.rs` is
# byte-identical before and after (diffed in `OUT_DIR`). The thirteen inline
# path parses go through `module_of` and `path_in`, `read_value` strips the
# same comments and still reports a malformed descriptor as `Io`, and `kind`,
# `tag_kind`, the throttle arms and the field metadata choose the same types.
# Only code went, so the ceiling rises.
#
#   defork  -266 lines, the model's tests rewritten  2814 -> 2814  2.6703 -> 2.6771
#
# `kodansu-model/src/lib.rs`'s seventeen tests keep their names and assert the
# same things. The expected `Field`s are built by `field` with only what each
# case sets, the descriptors are compact `json!` rather than raw strings, and
# the table-shaped tests (`type_mapping_test`, `version_range_*`) loop over
# their cases. Only code went, so the ceiling rises.
#
#   defork  -21 lines, the object-store engine root rewritten  2814 -> 2814  2.6771 -> 2.6746
#
# `kodansu-storage/src/dynostore.rs` keeps `DynoStore`, `Meta`, the transaction
# documents and every impl and signature. `produced`, `overlapping_transactions`
# and the `TxnDetail` start offsets share `produced_ranges`, and answer the same
# ranges, the same refusals and the same first clashing epoch per transaction.
# `dynostore/tests/txn_overlap.rs` (116 lines) pins those three down; it passes
# on the old body too. The new tests lower the ratio, and the ceiling follows.
#
#   defork  -8 lines, the fetch service's shell rewritten  2814 -> 2814  2.6746 -> 2.6749
#
# `kodansu-storage/src/service/fetch.rs` keeps `FetchService`, `Budget`, the
# fetch loop and every impl, signature and cited comment. Its doctest moves
# from `FETCH_CONCURRENCY`'s doc comment, where it had drifted, onto
# `FetchService`, and fetches the same partition; the three record-less
# partition answers share `recordless`; `serve` reads the same isolation, wait
# and byte bounds. Only code went, so the ceiling rises.
#
#   defork  -189 lines, the optimistic-concurrency document rewritten  2814 -> 2814  2.6749 -> 2.6797
#
# `kodansu-storage/src/dynostore/opticon.rs` keeps `OptiCon`, `DataVersion`,
# every impl and signature and every cited comment. The six reads and writes
# share `count`, `noted`, `guard`, `version_of`, `encoded` and `put_options`;
# they count and log the same requests and failures, retry the same
# conflicts, and keep `with` reading the value even when its refresh failed,
# as the eager `.and` did. The six tests assert the same values through
# `store`, `stored`, `next` and `bump`. Only code went, so the ceiling rises.
#
#   defork  -112 lines, the metadata etag cache rewritten  2814 -> 2814  2.6797 -> 2.6818
#
# `kodansu-storage/src/dynostore/metadata.rs` keeps `Cache`, `CacheEntry`, every
# impl and signature and every cited comment. `get_opts` decides the same hit,
# miss, no-match, coalesced and uncached outcomes in one `match` and counts
# them through `tally`; both memo insertions go through `memoize`, which
# counts the same add, existing and replace; the metric statics share
# `counter`. The upstream tests keep their names and assertions on top of
# `six`, `revalidating` and `unchanged`. The ceiling follows the ratio.
#
#   defork  -56 lines, the produce batcher's bodies rewritten  2814 -> 2814  2.6818 -> 2.6825
#
# `kodansu-storage/src/batch.rs` keeps `ProduceRequestBatcher`, `Ticket`, the
# request and response types, the delegation macros and every impl,
# signature and cited comment. `send_queued` takes the same queue, produces
# one combined batch and wakes the same owners under the same lock;
# `batched_produce` queues, triggers on size or patience and counts rounds as
# before; `update_metrics` still records both gauges before answering the
# first failure; `combine` shifts the same offsets and timestamps. The
# metric statics share `counter`. The tests come in a follow-up. The ceiling
# follows the ratio.
#
#   defork  -170 lines, the produce batcher's tests rewritten  2814 -> 2814  2.6825 -> 2.6864
#
# `kodansu-storage/src/batch.rs`'s tests keep their names and assertions. The
# two window tests share `produced_in_window`, which spawns the same produces
# in the same order before the same paused-time advance; `into_batch` is one
# `into_batches`; `combine_batches` walks its table instead of spelling twelve
# index blocks, so it no longer needs the #555 complexity allow. The #551
# recorder macros are untouched. Only code went, so the ceiling rises.
#
#   defork  -310 lines, the produce service rewritten  2814 -> 2814  2.6864 -> 2.6939
#
# `kodansu-storage/src/service/produce.rs` keeps `ProduceService`, `OnAdmitted`,
# `Admitted`, the admit-then-complete flow and every impl, signature and cited
# comment. The three per-partition answers share `partition_answer`; `failed`
# logs the same three ways; a LogAppendTime batch gets the same wall-clock
# stamp; the doctest produces the same record, more compactly. The tests keep
# their names and assertions through `answered`, `produce`, `new_producer`
# and `record`. Only code went, so the ceiling rises.
#
#   defork  +2 lines, the storage crate root's types rewritten  2814 -> 2814  2.6939 -> 2.6939
#
# `kodansu-storage/src/lib.rs` keeps the `Storage` trait, every type, field,
# impl and signature and every cited comment. The crate doc and its two
# examples are reworded; the group-state accessors, `ConsumerGroupState`'s
# names, `TxnState`'s spellings and the add-partitions request split answer
# the same; the two member-less `DescribeGroups` answers share `memberless`.
# The `StorageContainer` builder's backend arms come in a follow-up. Two
# lines more code lower the ratio a hair, and the ceiling follows it.
#
#   defork  -45 lines, the storage container's backends on two helpers  2814 -> 2814  2.6939 -> 2.6950
#
# `StorageContainer`'s `build` keeps one arm per backend. The S3, GCS and
# Azure arms each built the same `DynoStore` over their object store, probed
# it, sealed it and put the same batcher in front of it; `engine` and
# `served` do that once, in the same order, and `memory://` takes `engine`
# alone as it took the chain alone. The progress bar and `METER` read the
# same. Only code went, so the ceiling rises.
#
#   refactor  -111 lines, AddPartitionsToTxn on the protocol's own types  2814 -> 2814  2.6950 -> 2.6971
#
# Lot E's second refactoring (Popsink/data-plane#5884): `TxnAddPartitionsRequest`
# and `TxnAddPartitionsResponse` re-encoded the protocol's v0-3 / v4+ split, and
# are gone. `Storage::txn_add_partitions` takes and answers the
# `kodansu-sans-io` types; each engine matches the two shapes itself and answers
# through `added_by_topic` / `added_by_transaction`, which build the response
# the service used to. Only code went, so the ceiling rises.
#
#   refactor  +120 lines, Storage split into five domain traits  2814 -> 2814  2.6971 -> 2.6940
#
# Lot E's first refactoring (Popsink/data-plane#5884). `Storage` is now
# `MetadataStorage + LogStorage + GroupStorage + TxnStorage + PrincipalStorage`
# with a blanket impl, so every `G: Storage` and `Arc<dyn Storage>` reads as
# before. `delegate.rs` hands its signatures over in one block per trait and
# each expander emits one impl per block; `DynoStore` and `Null` implement the
# five. Modules that call engine methods on a concrete type import the traits
# they use. The new trait docs are doc comments, so the ratio falls and the
# ceiling follows it.
#
#   bench  +209 lines, the storage hot path benched  2814 -> 2814  2.6940 -> 2.6899
#
# `kodansu-storage/benches/hot_path.rs` (#750), lot E's before/after benchmark:
# produce, fetch and metadata through the public services over `memory://`.
# A bench is tracked Rust like any other, so it is counted; it has no `//`, so
# the ratio falls. #750 left the ceiling where it was, and this entry lowers it.
#
#   defork  -8 lines, the object-store version conversions rewritten  2814 -> 2814  2.6899 -> 2.6901
#
# `os.rs`, the last file of lot E (Popsink/data-plane#5884): the four `From`
# impls between `Version` and `object_store`'s types destructure instead of
# copying field by field, exhaustively where both sides are two fields, so a
# third field is a compile error rather than a silent drop. Only code went, so
# the ceiling rises.
#
#   defork  +44 lines, the record rewritten, and a record-batch bench  2814 -> 2814  2.6902 -> 2.6888
#
# Lot F's first file (Popsink/data-plane#5885): `record.rs`'s bodies, tests and
# module docs. `benches/record_bench.rs` comes with it, because `decode_bench`
# never inflates a batch and so never reaches a record: it deflates and inflates
# a hundred records, uncompressed and LZ4. The bench has no `//`, so the ratio
# falls and the ceiling follows it.
#
#   defork  -98 lines, the inflated batch rewritten  2814 -> 2813  2.6888 -> 2.6903
#
# `record/inflated.rs` (Popsink/data-plane#5885). The two conversions from a
# deflated batch share `inflate`, and keep their difference: the owned one
# validates the attributes and clears the compression, the borrowed one copies
# them. The batch builder's size is the same 45 fixed bytes, without the
# narration on the CRC's width; compaction counts superseded records in one
# pass. More code went than comment, so the ceiling rises.
#
#   defork  -37 lines, the deflated batch's bodies rewritten  2813 -> 2802  2.6903 -> 2.6803
#
# `record/deflated.rs`'s production half (Popsink/data-plane#5885); its tests
# follow separately. `FIXED_BATCH_LENGTH` lists its fields in a doc comment
# instead of eleven `//` lines, one per field; the cited decisions (#253, #271,
# #320) stay where they were. Comment went faster than code, so the ratio falls
# and the ceiling follows it.
#
#   defork  -193 lines, the deflated batch's tests rewritten  2802 -> 2800  2.6803 -> 2.6824
#
# `record/deflated.rs`'s tests (Popsink/data-plane#5885). The gzip, zstd and
# LZ4 tests were one round trip written three times; they share `round_trip`
# over the same wire bytes, now constants. The LZ4 descriptor test keeps its
# #253 reasoning as a doc comment. More code went than comment, so the ceiling
# rises.
#
#   defork  -113 lines, the group consumer rewritten  2800 -> 2790  2.6824 -> 2.6758
#
# `consumer.rs` (Popsink/data-plane#5885). `next_action` counted a response's
# error code and rebuilt a join request in nine arms; `count` and `rejoin` now
# do it once each, and the leader's and follower's sync and the synced
# assignment are their own functions. Its `// Join`, `// Sync` and
# `// Heartbeat` banners went with the arms they introduced, so the ratio falls
# and the ceiling follows it.
#
#   defork  +95 lines, the protocol encoder rewritten, and an encode bench  2790 -> 2790  2.6758 -> 2.6743
#
# `ser.rs`'s `Encoder` (Popsink/data-plane#5885); `RecordBatchEncoder` follows
# separately. Length prefixes go through `length`, infallible writes through
# `put`, a nested field's lookup through `nested`, and record batches through
# `records`, which keeps the #312 reasoning. `benches/encode_bench.rs` comes
# with it: nothing measured encoding before, and every response is encoded.
# The bench has no `//`, so the ratio falls and the ceiling follows it.
#
#   defork  -2 lines, the record batch encoder rewritten  2790 -> 2790  2.6743 -> 2.6745
#
# `ser.rs`'s `RecordBatchEncoder`, its other half (Popsink/data-plane#5885).
# Writes go through its own `put`; refusals through `unexpected` and
# `unnamed`. Nearly every line it keeps from upstream is a trait method's
# signature. A little code went and no comment, so the ceiling rises.
#
#   defork  -119 lines, the protocol decoder rewritten  2823 -> 2823  2.6151 -> 2.6180
#
# `de.rs`, the decoder that mirrors `ser.rs` (DEV-809). Reads go through
# `fixed` and `octets`, lengths through `compact_length`, `bytes_length` and
# `nullable_length`, refusals through `unexpected`. A record batch is split out
# of the records rather than copied, which is most of a 30% faster decode.
# `decode_bench` gains a produce request and a fetch response either side of
# flexible, with no `//`. Code went and no comment, so the ratio rises; the
# ceiling had drifted 0.06 above main since the encoder, and comes back down to
# the measured value.
#
#   defork  -329 lines, the sans-io build script rewritten  2823 -> 2823  2.6180 -> 2.6260
#
# `kodansu-sans-io/build.rs` (DEV-811). The tagged structs and their mezzanine
# twins were emitted by two copies each of the same derive, field conversion
# and tag-buffer code, in `message_struct` and `common_struct`; `derives`,
# `declaration`, `conversion`, `carried`, `tag_read`, `tag_written` and
# `builders` now say each once, and `Body`'s match arms come from one
# repetition over the message names. The generated `generate.rs` is byte for
# byte what it was. Code went and no comment, so the ratio rises.
#
#   defork  -5173 lines, the golden fixtures captured off a broker  2823 -> 2822  2.6260 -> 2.7509
#
# `kodansu-sans-io/tests/golden.rs` (DEV-812). Its 79 upstream byte tables
# and value literals become 41 files of frames captured off Apache Kafka under
# `tests/wire/`, which are not Rust and are not counted, behind one round
# trip. The seven Popsink fixtures stay, the encode-only four
# now set their field on a capture. `examples/wire_capture.rs` and
# `kodansu-broker/tests/wire_fixtures.rs` come with it, with no `//`. Thousands
# of lines of code went and one uncited comment, so the ratio rises and the
# ceiling follows the measured value.
#
#   defork  -343 lines, the sans-io crate root rewritten  2822 -> 2820  2.7509 -> 2.7582
#
# `kodansu-sans-io/src/lib.rs` (DEV-810). `ErrorCode`'s three 121-arm matches
# become one `error_codes!` table, and each other protocol enum's two
# directions one `wire_codes!` table, so a decode cannot disagree with its
# encode. Request and response frames share one sized-buffer encode. Of the two
# uncited `//`, the header's tag-buffer note now cites #312 and the snappy-java
# link moved into a doc comment. Far more code went than comment, so the ratio
# rises and the ceiling follows it.
#
#   DEV-1128  +942 lines, retention per topic  2820 -> 2824  2.7582 -> 2.7363
#
# `dynostore/expiry.rs` plans what a prefix may expire from each topic's own
# retention, and its tests are most of the lines. Far more code than comment
# came in, so the ceiling comes down.
#
#   DEV-1129  +500 lines, a hole bounds compaction where it is  2824 -> 2818  2.7363 -> 2.7202
#
# `kodansu-storage/src/dynostore/compaction.rs` (DEV-1129). What arms the
# coverage guard is said once, in `select_compaction_run`'s doc comment, not
# also in a body. The hole memo and its tests bring code and no `//` but one,
# so the ratio falls and the ceiling follows it.
#
#   DEV-1130  +445 lines, a prefix for a retain-forever topic  2818 -> 2818  2.7202 -> 2.7131
#
# `kodansu-storage/src/dynostore/routing.rs` (DEV-1130). Maintenance asks one
# function for a topic's prefix instead of deriving it in four places. The tests
# bring code and no `//`, so the ratio falls and the ceiling follows it.
#
# The number lives here and nowhere else, unlike `coverage-ci`'s floor, which
# `pr.yml` passes in: a second copy of a threshold this tight would mean `just
# comments` on a laptop passing while CI fails.
#
# `fuzz` is excluded the way every recipe above excludes it. `git ls-files` does
# the rest for free — `target/` and the generated `kodansu-sans-io` code are not
# tracked, so neither can be counted.

# Non-doc comment density per file and repo-wide, failing over ceiling%.
comments ceiling="2.7131" top="12":
    #!/usr/bin/env bash
    set -euo pipefail
    # One awk over the whole list, deliberately not `| xargs awk`: xargs would
    # split a long list into batches and print a passing total per batch, so the
    # gate would quietly stop covering the tree it outgrew. This form fails loudly
    # instead (`argument list too long`) — ~10 kB of paths today against an
    # ARG_MAX of 256 kB.
    files=()
    while IFS= read -r f; do files+=("$f"); done \
      < <(git ls-files '*.rs' | grep -v '^fuzz/')
    awk -v ceiling='{{ ceiling }}' -v top='{{ top }}' -f etc/comments.awk "${files[@]}"

miri:
    cargo +nightly miri test --no-fail-fast --all-features

docker-build:
    docker build --tag ghcr.io/popsink/kodansu --tag ghcr.io/popsink/tansu --no-cache --progress plain --debug .

docker-build-cross:
    docker build --tag ghcr.io/popsink/kodansu --tag ghcr.io/popsink/tansu --no-cache --progress plain --platform linux/amd64,linux/arm64 --debug .

minio-up: (docker-compose-up "minio")

minio-down: (docker-compose-down "minio")

minio-mc +args:
    docker compose exec minio /usr/bin/mc {{ args }}

minio-local-alias: (minio-mc "alias" "set" "local" "http://localhost:9000" "minioadmin" "minioadmin")

minio-tansu-bucket: (minio-mc "mb" "local/tansu")

minio-ready-local: (minio-mc "ready" "local")

azurite-up: (docker-compose-up "azurite")

azurite-down: (docker-compose-down "azurite")

# The container, which Azurite starts without. `etc/azurite-container.py` says
# why this is a signed REST call rather than a CLI: Azurite ships no client, and
# the Azure CLI image is ~500 MB to pull on a per-PR job.
azurite-tansu-container:
    python3 etc/azurite-container.py tansu

tansu-up: (docker-compose-up "tansu")

tansu-down: (docker-compose-down "tansu")

jaeger-up: (docker-compose-up "jaeger")

jaeger-down: (docker-compose-down "jaeger")

prometheus-up: (docker-compose-up "prometheus")

prometheus-down: (docker-compose-down "prometheus")

grafana-up: (docker-compose-up "grafana")

grafana-down: (docker-compose-down "grafana")

grafana-ui:
    open http://localhost:3000

docker-compose-up *args:
    docker compose --ansi never --progress plain up --no-color --quiet-pull --wait --detach {{ args }}

docker-compose-down *args:
    docker compose down --remove-orphans --volumes {{ args }}

ps:
    docker compose ps

docker-compose-logs *args:
    docker compose logs {{ args }}

docker-prune:
    docker system prune --force

docker-rm-f:
    docker rm --force tansu

list-topics:
    kafka-topics --bootstrap-server ${ADVERTISED_LISTENER} --command-config command.properties --list

list-topics-plain:
    kafka-topics --bootstrap-server ${ADVERTISED_LISTENER} --command-config command-plain.properties --list

list-topics-scram-256:
    kafka-topics --bootstrap-server ${ADVERTISED_LISTENER} --command-config command-scram-256.properties --list

list-topics-scram-512:
    kafka-topics --bootstrap-server ${ADVERTISED_LISTENER} --command-config command-scram-512.properties --list

user-create user password profile mechanism="scram512":
    target/{{ replace(profile, "dev", "debug") }}/kodansu user create {{ user }} {{ password }} --mechanism {{ mechanism }}

add-alice-user profile="dev": (user-create "alice" "secret" profile "scram256") (user-create "alice" "secret" profile "scram512")

user-delete user profile mechanism="scram512":
    target/{{ replace(profile, "dev", "debug") }}/kodansu user delete {{ user }} --mechanism {{ mechanism }}

delete-alice-user profile="dev": (user-delete "alice" profile "scram256") (user-delete "alice" profile "scram512")

# add-alice-user:
#    kafka-configs --alter --add-config "SCRAM-SHA-256=[iterations=8192,password=secret],SCRAM-SHA-512=[iterations=8192,password=secret]" --entity-type users --entity-name alice --bootstrap-server localhost:9092

test-topic-describe:
    kafka-topics --bootstrap-server ${ADVERTISED_LISTENER} --describe --topic test

test-topic-create:
    kafka-topics --bootstrap-server ${ADVERTISED_LISTENER} --config cleanup.policy=compact --partitions=3 --replication-factor=1 --create --topic test

test-topic-create-1m-retention:
    kafka-topics --bootstrap-server ${ADVERTISED_LISTENER} --config cleanup.policy=delete --config retention.ms=60000 --partitions=3 --replication-factor=1 --create --topic test

test-topic-alter:
    kafka-configs --bootstrap-server ${ADVERTISED_LISTENER} --alter --entity-type topics --entity-name test --add-config retention.ms=3600000,retention.bytes=524288000

test-topic-delete:
    kafka-topics --bootstrap-server ${ADVERTISED_LISTENER} --delete --topic test

test-topic-get-offsets-earliest:
    kafka-get-offsets --bootstrap-server ${ADVERTISED_LISTENER} --topic test --time earliest

test-topic-get-offsets-latest:
    kafka-get-offsets --bootstrap-server ${ADVERTISED_LISTENER} --topic test --time latest

test-topic-produce:
    echo "h1:pqr,h2:jkl,h3:uio	qwerty	poiuy\nh1:def,h2:lmn,h3:xyz	asdfgh	lkj\nh1:stu,h2:fgh,h3:ijk	zxcvbn	mnbvc" | kafka-console-producer --bootstrap-server ${ADVERTISED_LISTENER} --topic test --property parse.headers=true --property parse.key=true

test-topic-consume:
    kafka-console-consumer --bootstrap-server ${ADVERTISED_LISTENER} --consumer-property fetch.max.wait.ms=15000 --group test-consumer-group --topic test --from-beginning --property print.timestamp=true --property print.key=true --property print.offset=true --property print.partition=true --property print.headers=true --property print.value=true

test-consumer-group-describe:
    kafka-consumer-groups --bootstrap-server ${ADVERTISED_LISTENER} --group test-consumer-group --describe

consumer-group-list:
    kafka-consumer-groups --bootstrap-server ${ADVERTISED_LISTENER} --list

test-reset-offsets-to-earliest:
    kafka-consumer-groups --bootstrap-server ${ADVERTISED_LISTENER} --group test-consumer-group --topic test:0 --reset-offsets --to-earliest --execute

topic-create topic *args:
    target/debug/kodansu topic create {{ topic }} {{ args }}

topic-delete topic:
    target/debug/kodansu topic delete {{ topic }}

kafka-proxy:
    docker run -d -p 19092:9092 apache/kafka:3.9.0

kafka39:
    docker run --rm -p 9092:9092 apache/kafka:3.9.0

kafka41:
    docker run --rm -p 9092:9092 apache/kafka:4.1.0

codespace-create:
    gh codespace create \
        --repo $(gh repo view --json nameWithOwner --jq .nameWithOwner) \
        --branch $(git branch --show-current) \
        --machine basicLinux32gb

codespace-delete:
    gh codespace ls \
        --repo $(gh repo view \
            --json nameWithOwner \
            --jq .nameWithOwner) \
        --json name \
        --jq '.[].name' | xargs --no-run-if-empty -n1 gh codespace delete --codespace

codespace-logs:
    gh codespace logs \
        --codespace $(gh codespace ls \
            --repo $(gh repo view \
                --json nameWithOwner \
                --jq .nameWithOwner) \
            --json name \
            --jq '.[].name')

codespace-ls:
    gh codespace list \
        --repo $(gh repo view \
            --json nameWithOwner \
            --jq .nameWithOwner)

codespace-ssh:
    gh codespace ssh \
        --codespace $(gh codespace ls \
            --repo $(gh repo view \
                --json nameWithOwner \
                --jq .nameWithOwner) \
            --json name \
            --jq '.[].name')

all: test miri

flamegraph *args:
    cargo flamegraph {{ args }}

benchmark-flamegraph: build docker-compose-down minio-up minio-ready-local minio-local-alias minio-tansu-bucket prometheus-up grafana-up
    flamegraph -- target/debug/kodansu broker 2>&1  | tee broker.log

benchmark: build docker-compose-down minio-up minio-ready-local minio-local-alias minio-tansu-bucket prometheus-up grafana-up
    target/debug/kodansu broker 2>&1  | tee broker.log

otel profile="dev" *args: build docker-compose-down minio-up minio-ready-local minio-local-alias minio-tansu-bucket prometheus-up grafana-up
    OTEL_METRIC_EXPORT_INTERVAL=5000 OTEL_EXPORTER_OTLP_ENDPOINT="http://localhost:9090/api/v1/otlp/" target/{{ replace(profile, "dev", "debug") }}/kodansu broker {{ args }}  | tee broker.log

otel-up: docker-compose-down minio-up minio-ready-local minio-local-alias minio-tansu-bucket prometheus-up grafana-up tansu-up

kodansu-broker profile *args:
    target/{{ replace(profile, "dev", "debug") }}/kodansu broker {{ args }} 2>&1 >broker.log

flamegraph-kodansu-broker profile *args:
    #!/usr/bin/env zsh
    export RUST_LOG=warn
    flamegraph --verbose -- ./target/{{ replace(profile, "dev", "debug") }}/kodansu broker {{ args }}

# run a debug broker with configuration from .env
broker *args: build docker-compose-down prometheus-up grafana-up minio-up minio-ready-local minio-local-alias minio-tansu-bucket (kodansu-broker "debug" args)

# run a release broker with configuration from .env
broker-release *args: release docker-compose-down prometheus-up grafana-up minio-up minio-ready-local minio-local-alias minio-tansu-bucket (kodansu-broker "release" args)

# teardown compose, rebuild: minio and tansu bucket
server: (cargo-build "--bin" "kodansu") docker-compose-down minio-up minio-ready-local minio-local-alias minio-tansu-bucket
    target/debug/kodansu broker 2>&1  | tee broker.log

gdb: (cargo-build "--bin" "kodansu") docker-compose-down minio-up minio-ready-local minio-local-alias minio-tansu-bucket
    rust-gdb --args target/debug/kodansu broker

lldb: (cargo-build "--bin" "kodansu") docker-compose-down minio-up minio-ready-local minio-local-alias minio-tansu-bucket
    rust-lldb target/debug/kodansu broker

ci: docker-compose-down minio-up minio-ready-local minio-local-alias minio-tansu-bucket

broker-memory profile="profiling": (build profile "dynostore") (kodansu-broker profile "--storage-engine=memory://")

broker-null profile="profiling": (build profile "default") (kodansu-broker profile "--storage-engine=null://")

s3-up: docker-compose-down minio-up minio-ready-local minio-local-alias minio-tansu-bucket

broker-s3 profile="profiling": (build profile "dynostore") s3-up (kodansu-broker profile "--storage-engine=s3://tansu/")

# Azurite and the `tansu` container, the `s3-up` shape for ADLS Gen2 (#420).
az-up: docker-compose-down azurite-up azurite-tansu-container

# `AZURE_STORAGE_USE_EMULATOR` is set here rather than in `.env` on purpose: it
# rewrites the account to Azurite's development pair and the endpoint to
# `AZURITE_BLOB_STORAGE_URL` (default `http://127.0.0.1:10000`), so a stray copy
# of it in an operator's environment would silently point a real deployment at
# localhost. `broker-s3` can take its credentials from `.env` because
# `AWS_ENDPOINT` fails loudly when it is wrong; this does not.
broker-az profile="profiling": (build profile "dynostore") az-up
    AZURE_STORAGE_USE_EMULATOR=true \
      target/{{ replace(profile, "dev", "debug") }}/kodansu broker \
      --storage-engine=az://tansu/ 2>&1 >broker.log

samply-null profile="profiling":
    cargo build --profile {{ profile }} --bin kodansu
    RUST_LOG=warn samply record ./target/{{ replace(profile, "dev", "debug") }}/kodansu --storage-engine=null://sink

flamegraph-null profile="profiling": (build profile "default") (flamegraph-kodansu-broker profile "--storage-engine=null://sink")

flamegraph-memory profile="profiling": (build profile "dynostore") (flamegraph-kodansu-broker profile "--storage-engine=memory://tansu/")

flamegraph-s3 profile="profiling": (build profile "dynostore") docker-compose-down minio-up minio-ready-local minio-local-alias minio-tansu-bucket (flamegraph-kodansu-broker profile "--storage-engine=s3://tansu/")

consumer-perf num_records="1000" topic="test":
    kafka-consumer-perf-test --topic {{ topic }} --num-records {{ num_records }} --bootstrap-server ${ADVERTISED_LISTENER}

soak-producer-perf seconds throughput="1000" record_size="1024":
    kafka-producer-perf-test --topic test --warmup-records {{ throughput }} --num-records $(({{ seconds }} * {{ throughput }})) --record-size {{ record_size }} --throughput {{ throughput }} --command-property bootstrap.servers=${ADVERTISED_LISTENER}

soak-producer-perf-500: (soak-producer-perf "600" "500" "1024")

soak-producer-perf-1000: (soak-producer-perf "3600" "1000" "1024")

producer-perf throughput="1000" record_size="1024" num_records="100000" topic="test":
    kafka-producer-perf-test --topic {{ topic }} --warmup-records {{ throughput }} --num-records $(({{ num_records }} + {{ throughput }})) --record-size {{ record_size }} --throughput {{ throughput }} --command-property bootstrap.servers=${ADVERTISED_LISTENER}

producer-perf-10: (producer-perf "10")

producer-perf-1000: (producer-perf "1000" "1024" "25000")

producer-perf-2000: (producer-perf "2000" "1024" "50000")

producer-perf-3000: (producer-perf "3000" "1024" "75000")

producer-perf-4000: (producer-perf "4000" "1024" "100000")

producer-perf-5000: (producer-perf "5000" "1024" "125000")

producer-perf-6000: (producer-perf "6000" "1024" "150000")

producer-perf-7000: (producer-perf "7000" "1024" "175000")

producer-perf-8000: (producer-perf "8000" "1024" "200000")

producer-perf-9000: (producer-perf "9000" "1024" "225000")

producer-perf-10000: (producer-perf "10000" "1024" "250000")

producer-perf-15000: (producer-perf "15000" "1024" "375000")

producer-perf-20000: (producer-perf "20000" "1024" "500000")

producer-perf-30000: (producer-perf "30000" "1024" "750000")

producer-perf-40000: (producer-perf "40000" "1024" "1000000")

producer-perf-45000: (producer-perf "45000" "1024" "1100000")

producer-perf-50000: (producer-perf "50000" "1024" "1250000")

producer-perf-60000: (producer-perf "60000" "1024" "1500000")

producer-perf-70000: (producer-perf "70000" "1024" "1750000")

producer-perf-80000: (producer-perf "80000" "1024" "2000000")

producer-perf-90000: (producer-perf "90000" "1024" "2250000")

producer-perf-100000: (producer-perf "100000" "1024" "2500000")

producer-perf-200000: (producer-perf "200000" "1024" "5000000")

producer-perf-300000: (producer-perf "300000" "1024" "7500000")

producer-perf-400000: (producer-perf "400000" "1024" "10000000")

producer-perf-500000: (producer-perf "500000" "1024" "12500000")

producer-perf-600000: (producer-perf "600000" "1024" "15000000")

producer-perf-1000000: (producer-perf "1000000" "1024" "25000000")

ps-tansu-rss:
    ps -p $(pgrep kodansu) -o rss= | awk '{print $1/1024 " MB"}'

telemetry-topic-create: (topic-create "telemetry" "--config" "tansu.virtual=true")

telemetry-consume:
    kafka-console-consumer \
        --bootstrap-server ${ADVERTISED_LISTENER} \
        --timeout-ms=15000 \
        --group telemetry-consumer-group \
        --topic telemetry \
        --from-beginning \
        --formatter-property print.timestamp=true \
        --formatter-property print.key=true \
        --formatter-property print.offset=true \
        --formatter-property print.partition=true \
        --formatter-property print.headers=true \
        --formatter-property print.value=true

telemetry-vrm-consume vrm="SK06 YPM":
    kafka-console-consumer \
        --bootstrap-server ${ADVERTISED_LISTENER} \
        --timeout-ms=15000 \
        --group telemetry-sk06-consumer-group \
        --topic 'telemetry/"{{ vrm }}"' \
        --from-beginning \
        --formatter-property print.timestamp=true \
        --formatter-property print.key=true \
        --formatter-property print.offset=true \
        --formatter-property print.partition=true \
        --formatter-property print.headers=true \
        --formatter-property print.value=true

group-consumer-example topics="test":
    cargo run --package kodansu-client --example group_consumer -- --topics {{ topics }}
