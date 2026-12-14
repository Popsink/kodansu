// Copyright ⓒ 2024-2025 Peter Morgan <peter.james.morgan@gmail.com>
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

use kodansu_broker::TracingFormat;
use kodansu_broker::otel;
use kodansu_cli::Cli;
use kodansu_cli::Result;
use kodansu_sans_io::ErrorCode;

// The docker image is a statically linked musl binary: without a custom
// allocator it would use musl's malloc, which contends badly across threads.
//
// jemalloc rather than mimalloc, for one reason: it can be *asked* what it is
// holding. In production the broker's RSS is 1.0-3.0 GiB while every structure
// that can be sized accounts for ~0.4 GiB of it, and `tansu-maintain` — the same
// binary, the same object store, more index work, no Kafka clients — runs the
// whole time at 90-290 MiB. Nothing in the process could say whether the rest is
// live heap or memory the allocator has kept, and that is the fork every
// subsequent decision hangs off. `libmimalloc-sys` exports only the allocation
// functions, so reading mimalloc's own counters needs an `extern "C"` block of
// our own and `unsafe_code` is `forbid`den workspace-wide; `tikv-jemalloc-ctl`
// reports the same class of numbers through a safe API. See
// `kodansu-broker/src/otel/allocator.rs`.
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

const CLIENT_ERROR_MESSAGE: &str = "A client error occurred. Possible causes:
  • No network connection
  • The server is down or unreachable
  • Incorrect hostname or port
  • Firewall or proxy blocking the connection
  • TLS/SSL certificate issues (if applicable)

Check your internet connection, verify the server address, and try again.";

#[tokio::main]
async fn main() -> Result<ErrorCode> {
    _ = dotenv::dotenv();
    let _guard = otel::init(TracingFormat::Text)?;

    let outcome = Cli::main().await;
    match &outcome {
        Ok(ErrorCode::None) => tracing::debug!("{}", ErrorCode::None),
        Ok(code) => tracing::error!("{code}"),
        Err(kodansu_cli::Error::Topic(kodansu_cli::topic::Error::Client(_))) => {
            tracing::error!("{CLIENT_ERROR_MESSAGE}");
        }
        Err(kodansu_cli::Error::Topic(failure)) => {
            tracing::error!("Unknown error occurred during command: {failure}");
        }
        Err(failure) => tracing::error!("Unknown error occurred during command: {failure}"),
    }
    outcome
}
