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

use std::net::AddrParseError;
use std::num::TryFromIntError;
use std::str::FromStr;
use std::sync::{Arc, LazyLock, PoisonError};
use std::time::{Duration, SystemTimeError};
use std::{fmt, io, result};

use kodansu_sans_io::ErrorCode;
use opentelemetry::metrics::Meter;
use opentelemetry::{InstrumentationScope, global};
use opentelemetry_otlp::ExporterBuildError;
use opentelemetry_semantic_conventions::SCHEMA_URL;
use tokio::sync::broadcast::error::SendError;
use tokio::task::JoinError;
use tracing_subscriber::filter::ParseError;

pub mod broker;
pub mod coordinator;
pub mod otel;
pub mod service;

#[derive(Copy, Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum CancelKind {
    Interrupt,
    Terminate,
}

/// How long the process waits for its own shutdown to finish before it stops
/// waiting and aborts what is left.
///
/// `Terminate` is the autoscaler taking a replica away, and the broker's drain
/// answers every in-flight request before the accept loop returns (#361) — so
/// the patience has to outlast the drain, or the abort lands in the middle of
/// it and undoes the thing it exists for. It is deliberately above
/// `broker::DRAIN_TIMEOUT` rather than equal to it: the drain is what decides
/// when to give up, and this is only the backstop for a drain that never
/// returns at all.
///
/// `Interrupt` is a human at a terminal who wants out now, and gets it.
impl From<CancelKind> for Duration {
    fn from(cancellation: CancelKind) -> Self {
        let patience_secs = match cancellation {
            CancelKind::Interrupt => 0,
            CancelKind::Terminate => 35,
        };
        Duration::from_secs(patience_secs)
    }
}

pub const NODE_ID: i32 = 111;

/// The default cap on a request frame, Kafka's `socket.request.max.bytes`
/// (#477).
///
/// Re-exported from the service layer that enforces it so the CLI can name the
/// default without depending on `kodansu-service`, the same way it names
/// [`NODE_ID`].
pub const SOCKET_REQUEST_MAX_BYTES: usize = kodansu_service::TcpContext::MAXIMUM_FRAME_SIZE;

/// Kafka's `connections.max.idle.ms` default (#605), re-exported for the CLI
/// on the same terms as [`SOCKET_REQUEST_MAX_BYTES`].
pub const CONNECTIONS_MAX_IDLE: Duration = kodansu_service::TcpContext::CONNECTIONS_MAX_IDLE;

/// TCP keepalive for an accepted connection (#605), re-exported so the CLI can
/// build one without depending on `kodansu-service`.
pub use kodansu_service::Keepalive;

pub(crate) static METER: LazyLock<Meter> = LazyLock::new(|| {
    let scope = InstrumentationScope::builder(env!("CARGO_PKG_NAME"));
    let scope = scope.with_version(env!("CARGO_PKG_VERSION"));
    global::meter_with_scope(scope.with_schema_url(SCHEMA_URL).build())
});

#[derive(Clone, Debug, thiserror::Error)]
pub enum Error {
    AddrParse(#[from] AddrParseError),
    Api(ErrorCode),
    Auth(#[from] kodansu_auth::Error),
    Client(#[from] kodansu_client::Error),
    ExporterBuild(Arc<ExporterBuildError>),

    Io(Arc<io::Error>),

    // `kodansu_service`'s TCP service stack requires `Error: From<JoinError>` to
    // spawn its per-connection tasks, so this variant is load-bearing even
    // though nothing in this crate names it.
    Join(Arc<JoinError>),
    Json(Arc<serde_json::Error>),
    KafkaProtocol(#[from] kodansu_sans_io::Error),

    Message(String),

    ParseFilter(Arc<ParseError>),
    Poison,

    Service(#[from] kodansu_service::Error),
    Storage(#[from] kodansu_storage::Error),
    SystemTime(#[from] SystemTimeError),

    TryFromInt(#[from] TryFromIntError),

    UnsupportedTracingFormat(String),
    Url(#[from] url::ParseError),
    Uuid(#[from] uuid::Error),
    Send(Arc<SendError<CancelKind>>),
}

impl kodansu_service::Classify for Error {
    fn severity(&self) -> kodansu_service::Severity {
        use kodansu_service::Severity;

        match self {
            // A retriable answer the broker returns on purpose. `NOT_COORDINATOR`
            // is what #243 added: when the forward hop to a group's owner fails,
            // answer retriably so the client retries against the real owner
            // rather than processing locally and splitting the group. Every pod
            // restart lands some forwards on a terminating peer, so every
            // rollout produces these by design (#289).
            Self::Api(
                ErrorCode::NotCoordinator
                | ErrorCode::CoordinatorLoadInProgress
                | ErrorCode::CoordinatorNotAvailable
                | ErrorCode::RebalanceInProgress
                | ErrorCode::NotLeaderOrFollower
                | ErrorCode::UnknownMemberId
                | ErrorCode::IllegalGeneration,
            ) => Severity::Expected,

            // The peer went away mid-request, or vanished and was reaped by
            // keepalive, which surfaces as `TimedOut` (#605).
            Self::Io(io)
                if matches!(
                    io.kind(),
                    io::ErrorKind::UnexpectedEof
                        | io::ErrorKind::BrokenPipe
                        | io::ErrorKind::ConnectionReset
                        | io::ErrorKind::TimedOut
                ) =>
            {
                Severity::Expected
            }

            // Any other API error is a real answer to a real client, and the
            // broker chose it — worth seeing, but it is not a broker failure.
            Self::Api(_) => Severity::Unexpected,

            // Defer to the layer that produced it rather than second-guessing.
            Self::Service(service) => service.severity(),

            _ => Severity::Failure,
        }
    }
}

impl From<JoinError> for Error {
    fn from(value: JoinError) -> Self {
        let shared = Arc::new(value);
        Error::Join(shared)
    }
}

impl From<serde_json::Error> for Error {
    fn from(value: serde_json::Error) -> Self {
        let shared = Arc::new(value);
        Error::from(shared)
    }
}

impl From<Arc<serde_json::Error>> for Error {
    fn from(value: Arc<serde_json::Error>) -> Self {
        Error::Json(value)
    }
}

impl From<ExporterBuildError> for Error {
    fn from(value: ExporterBuildError) -> Self {
        let shared = Arc::new(value);
        Error::ExporterBuild(shared)
    }
}

impl From<SendError<CancelKind>> for Error {
    fn from(value: SendError<CancelKind>) -> Self {
        let shared = Arc::new(value);
        Error::Send(shared)
    }
}

impl From<ParseError> for Error {
    fn from(value: ParseError) -> Self {
        let shared = Arc::new(value);
        Error::ParseFilter(shared)
    }
}

impl From<io::Error> for Error {
    fn from(value: io::Error) -> Self {
        let shared = Arc::new(value);
        Error::Io(shared)
    }
}

impl<T> From<PoisonError<T>> for Error {
    fn from(_value: PoisonError<T>) -> Self {
        Error::Poison
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_fmt(format_args!("{self:?}"))
    }
}

pub type Result<T, E = Error> = result::Result<T, E>;

#[derive(Copy, Clone, Debug)]
pub enum TracingFormat {
    Text,
    Json,
}

impl FromStr for TracingFormat {
    type Err = Error;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let format = match s {
            "text" => TracingFormat::Text,
            "json" => TracingFormat::Json,
            unknown => return Err(Error::UnsupportedTracingFormat(String::from(unknown))),
        };
        Ok(format)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use kodansu_service::{Classify, Severity};

    #[test]
    fn a_peer_reaped_by_keepalive_is_expected() {
        assert_eq!(
            Severity::Expected,
            Error::from(io::Error::from(io::ErrorKind::TimedOut)).severity()
        );
    }
}
