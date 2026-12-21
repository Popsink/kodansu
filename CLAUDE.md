# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project Overview

Kodansu is a stateless, Apache Kafka-compatible broker written in Rust. It is a drop-in replacement for Apache Kafka backed by an object store: S3, Google Cloud Storage, or in-memory (for tests). It started as a fork of [tansu](https://github.com/tansu-io/tansu) and is now developed independently (no upstream ports, no longer a GitHub fork); it is deliberately **object-store only** — the PostgreSQL/libSQL/SlateDB/Turso backends and the schema-registry validation + Iceberg/Delta/Parquet lakehouse have been removed (see #96).

The product is named **Kodansu**, and so are this repository (`Popsink/kodansu`;
the old path redirects), the binary (`kodansu`) and every crate (`kodansu-*`).
What still says `tansu` is deliberate: each is a contract with something outside
this repo that breaks silently when renamed, and is renamed on its own per
`docs/rename-kodansu.md` — the container image's old name (`ghcr.io/popsink/tansu`,
still pushed alongside `ghcr.io/popsink/kodansu` until every consumer has moved,
and the `/tansu` link to the binary inside it), the `tansu_*` metric prefix, the OTLP
`service.name` (`tansu-broker`, pinned in `kodansu-broker/src/otel.rs`), the
`tansu_cluster` / `tansu` cluster-id and bucket defaults, and `TANSU_*` environment
variables. **Use `kodansu` for new code identifiers, `Kodansu` in prose, and leave
those contracts alone.**

- Rust edition 2024, toolchain pinned in `rust-toolchain.toml`
- License: Apache-2.0
- `unsafe_code` is forbidden workspace-wide

## Build & Test Commands

The project uses `just` as a task runner (loads `.env` automatically).

```shell
just                 # default: fmt, build, test, clippy
just build           # build (dev profile)
just test            # nextest + doc tests
just test-workspace  # cargo nextest run --workspace --all-targets --all-features
just test-doc        # cargo test --workspace --doc --all-features
just clippy          # cargo clippy --workspace --all-features --all-targets -- -D warnings
just fmt             # cargo fmt --all --check
just comments        # non-doc comment density, and the gate on it
just check           # cargo check --workspace --all-features --all-targets
just coverage        # line coverage summary (needs cargo-llvm-cov)
just coverage-html   # browsable coverage report
```

Note: the `fuzz` crate depends on a C++ libfuzzer toolchain that is not always
present locally. When building/checking the whole workspace by hand, exclude it:
`cargo check --workspace --exclude fuzz --all-targets`.

Run a single test with nextest:
```shell
cargo nextest run --workspace --all-features -E 'test(test_name_here)'
```

### Local Development Environment

```shell
cp example.env .env    # then edit .env as needed (AWS_ENDPOINT for local minio, etc.)
just ci                # starts minio via docker compose
just broker            # build + start broker with full infrastructure
just broker-memory     # broker with in-memory backend only
just broker-s3         # broker with S3/minio backend only
```

Note: when running kodansu directly (not via docker compose), set `AWS_ENDPOINT="http://localhost:9000"` in `.env`.

## Architecture

Cargo workspace producing a single binary (`kodansu`) with subcommands: `broker` (default), `topic`, `user`.

The `proxy` and `perf` subcommands and their crates (`tansu-proxy`, `tansu-perf`, and `tansu-otel`, which existed only to serve the proxy) were removed — nothing in Kodansu deployed, documented or benchmarked with them. The broker's OTLP export is its own `kodansu-broker/src/otel.rs`.

### Key Crates

| Crate | Role |
|-------|------|
| `kodansu` | Binary entry point, subcommand dispatch |
| `kodansu-broker` | Kafka API broker: `Broker<G, S>` generic over Coordinator + Storage |
| `kodansu-sans-io` | **Code-generated** Kafka wire protocol (pure serde, no I/O) |
| `kodansu-service` | Network service layers built on `rama` (Layer/Service composition) |
| `kodansu-storage` | Storage abstraction: `Box<dyn Storage>` over the object store (`DynoStore`) and the `Null` engine, selected by `StorageContainer::builder` |
| `kodansu-client` | Async Kafka protocol client (rama service layers) |
| `kodansu-model` | Kafka JSON protocol definitions (used in build.rs) |
| `kodansu-cli` | Clap-based CLI argument parsing, and the topic administration behind `kodansu topic` (the former `tansu-topic` crate) |
| `kodansu-auth` | SASL/SCRAM authentication |

### Sans-I/O Code Generation (`kodansu-sans-io`)

`kodansu-sans-io/build.rs` reads ~185 official Kafka JSON message descriptors from `kodansu-sans-io/message/*.json` and generates typed Rust structs for every request/response pair. **Do not manually edit generated files.** The message JSON files are from upstream Apache Kafka.

### Service Layer Pattern (`kodansu-service`)

Uses `rama` crate for Layer/Service composition:
- `TcpBytesLayer` (TCP) -> `BytesFrameLayer` (bytes -> Kafka Frame) -> `FrameRouteService` (route to typed handlers) -> `FrameBytesLayer` -> `BytesTcpService`
- Same layering pattern used for broker, proxy, and CLI clients

### Storage (`kodansu-storage`)

Runtime dispatch through `Box<dyn Storage>`. `StorageContainer` is the builder
entry point and nothing more — the enum that used to dispatch here was never
constructed and was deleted in #279. There is a single real backend — the object
store (`DynoStore`) — plus a `Null` engine. The engine is selected from the URL
scheme:
- `memory://` - in-memory (tests / ephemeral)
- `s3://` - S3 / MinIO
- `gs://` - Google Cloud Storage

Object layout is create-only / immutable: coalesced segments carry a
self-describing footer index, and readers locate a sub-stream from the footer
alone (never from the filename). See `docs/` for the segment/coalescing and
multi-writer design notes.

### Broker Specifics

- Node ID is always **111** (single-node, stateless design - this is intentional)
- Group coordination in `kodansu-broker/src/coordinator/group/`
- `EnvVarExp<T>` wrapper allows CLI args with `${VAR}` references expanded at parse time
- All `Error` types implement `Clone` (non-Clone errors wrapped in `Arc`)

## Feature Flags

Default: `dynostore` (the object store). There are no alternate-backend or
lake feature flags any more.

## Testing Notes

- Tests use `cargo-nextest` (not `cargo test` for workspace tests)
- Test logs go to `logs/<crate-name>/` (one file per test thread, dirs must exist)
- Tests load `.env` via `dotenv().ok()`
- **No test needs a running service.** Every one builds its own
  `StorageContainer` over `memory://`, so `just test` works with no Docker and no
  minio. The corollary is that the S3 and GCS object stores are untested, and
  conditional put is exactly where `InMemory` and S3 differ — see
  `docs/testing.md`.

## CI Pipeline

`pr.yml` is the only workflow that runs on pull requests: fmt, comments, clippy,
check-no-default-features, build-storage, test, azurite and coverage in
parallel, summed up by `all-green`. `storage.yml` runs the S3 suite nightly, and
`publish.yml` pushes the image on `v*` tags, as both
`ghcr.io/popsink/kodansu` and `ghcr.io/popsink/tansu`.

There is no `check` job — `clippy` runs over the same selection and type-checks
before it lints. Branch protection still requires `test` alone, which is why
`test` has a `needs: [fmt, clippy]` gate; `docs/testing.md` has the one command
that moves it to `all-green` and lets the gate go.

There are no smoke tests. The upstream `smoke` job was gated on `github.actor == 'shortishly'`, so it never ran here; #282 deleted it.

## Key Files

| File | Purpose |
|------|---------|
| `justfile` | All build/test/run tasks |
| `example.env` | Template for local `.env` config |
| `compose.yaml` | Docker Compose: minio, grafana, jaeger, prometheus |
| `kodansu-sans-io/message/` | Kafka JSON protocol descriptors (upstream, ~185 files) |
| `kodansu-sans-io/build.rs` | Code generator: JSON descriptors -> Rust types |

## Comments

**Doc comments are encouraged; `//` inside a body is not.**

- `///` and `//!` are API documentation. Write them freely — `broken_intra_doc_links = "deny"` means rustdoc here is load-bearing, not decoration. They are exempt from every count below.
- A `//` comment inside a function body has to explain **why**. The default is no comment: if it says what the next line does, delete the comment and let the code say it, or rename something so the code says it better.
- The comments this repository keeps are decision records — why a constant is that number, why a branch exists, what broke without it — and they cite the issue they came from (`#276`, `#461`). That citation is what distinguishes a decision record from narration, so **a `//` block citing `#\d+` is exempt from the gate**; a block citing only a KIP is not.

`just comments` reports the split, per file and repo-wide, and fails past the ceiling. It counts `//` at the start of a line only — a trailing `g(); // …` is invisible to it, because 214 of the 312 lines in this tree with `//` past column 0 have it inside a string literal (`Url::parse("memory://tansu/")`), and telling the two apart means lexing Rust. Write the trailing ones as if they were counted.

The ceiling is a **ratchet at the measured value**, not a budget with room in it: **2.8335%** today, tight enough that a single added line of uncited narration turns the build red. It has moved twenty-eight times since the 2.8228% that introduced it, and never because anyone wrote narration — the ratio is non-doc over (non-doc + code), so a deletion raises it and a batch of new tests lowers it. Raising it is allowed and is the escape hatch — say why the real number moved. `etc/comments.awk` carries the counting model; `justfile`'s `comments` recipe carries the per-move reasoning.

## Lint Configuration

Workspace-level in `Cargo.toml`: `clippy::all = warn`, `unsafe_code = forbid`, `non_ascii_idents = forbid`, `rust_2018_idioms = deny`, `unreachable_pub = warn`, `broken_intra_doc_links = deny`. CI runs `clippy -- -D warnings` (all warnings are errors). Clippy has no comment-density lint of any kind, which is why the section above is a homegrown check.

Two lints outside `clippy::all` are on and thresholded in `clippy.toml` (#555): `too_many_lines` at **350** and `cognitive_complexity` at **34**. Both are ratchets set at the measured worst shipped function, on the same terms as the comment ceiling — lower them as functions shrink, and if you raise one, say why the real number moved. Clippy counts body lines with comments and blanks dropped, so its number is well under `wc -l` for the same function. Test and bench targets, and the generated protocol code, are exempted at the file or item level with a citation rather than by widening the threshold; `docs/testing.md` says why.
