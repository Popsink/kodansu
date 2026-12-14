// Copyright ⓒ 2024-2026 Peter Morgan <peter.james.morgan@gmail.com>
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

use std::path::{Path, PathBuf};
use std::str::FromStr as _;
use std::time::Duration;

use clap::Parser;
use kodansu_broker::broker::Broker;
use kodansu_broker::coordinator::group::administrator::Controller;
use kodansu_broker::coordinator::group::{ConsumerGroupConfig, MigrationPolicy};
use kodansu_broker::{Keepalive, NODE_ID, SOCKET_REQUEST_MAX_BYTES};
use kodansu_sans_io::ErrorCode;
use kodansu_storage::DEFAULT_CLEANUP_POLICY;
use kodansu_storage::{ArcDynStorage, QuotaLimits, TopicDefaults};
use kodansu_storage::{CONSUMER_HEARTBEAT_INTERVAL_MS, CONSUMER_SESSION_TIMEOUT_MS};
use owo_colors::OwoColorize as _;
use owo_colors::{Stream, Style};
use rustls::ServerConfig;
use rustls::pki_types::pem::PemObject as _;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use url::Url;

use super::DEFAULT_BROKER;
use crate::cli::storage_engines;
use crate::{EnvVarExp, Error, Result};

#[derive(Clone, Debug, Parser)]
pub(super) struct Arg {
    /// All members of the same cluster should use the same id
    #[arg(
        long,
        env = "CLUSTER_ID",
        default_value = "tansu_cluster",
        visible_alias = "kafka-cluster-id"
    )]
    cluster_id: String,

    /// The broker will listen on this address
    #[arg(
        long,
        env = "LISTENER_URL",
        default_value = "tcp://0.0.0.0:9092",
        visible_alias = "kafka-listener-url"
    )]
    listener_url: EnvVarExp<Url>,

    /// This location is advertised to clients in metadata
    #[arg(
        long,
        env = "ADVERTISED_LISTENER_URL",
        default_value = DEFAULT_BROKER,
        visible_alias = "kafka-advertised-listener-url"
    )]
    advertised_listener_url: EnvVarExp<Url>,

    /// Storage engine examples are: memory://tansu/, s3://tansu/ or gs://tansu/
    #[arg(long, env = "STORAGE_ENGINE", default_value = "memory://tansu/")]
    storage_engine: EnvVarExp<Url>,

    /// OTEL Exporter OTLP endpoint
    #[arg(long, env = "OTEL_EXPORTER_OTLP_ENDPOINT")]
    otlp_endpoint_url: Option<EnvVarExp<Url>>,

    /// When present, client authentication is required
    #[arg(long)]
    authentication: bool,

    // Each `requires` the other, so a half-configured pair is rejected at parse
    // time instead of quietly becoming a plaintext listener. These two used to
    // share `group = "tls"`, and a clap group is mutually exclusive by default:
    // `--cert x --key y` was *refused*, so TLS was unreachable from the CLI even
    // before `Broker::listen` dropped the acceptor it had built (#358).
    /// Transport Layer Security certificate chain (PEM). With --key, the client listener is TLS only.
    #[arg(long, requires = "key")]
    cert: Option<PathBuf>,

    /// Transport Layer Security private key (PEM), for the --cert chain
    #[arg(long, requires = "cert")]
    key: Option<PathBuf>,

    /// Default `cleanup.policy` applied to topics created without one (Kafka default: delete). Set empty to store no policy; note the engine still reads absent as delete, so this does NOT give infinite retention — use retention.ms=-1 per topic for that.
    #[arg(long, env = "DEFAULT_CLEANUP_POLICY", default_value = DEFAULT_CLEANUP_POLICY)]
    default_cleanup_policy: String,

    /// Default `retention.ms` applied to delete-policy topics created without one (Kafka default: 7 days). Accepts a duration (7days, 12h), or -1/infinite/forever to retain forever.
    #[arg(long, env = "DEFAULT_RETENTION", value_parser = parse_retention_ms, default_value = "7days")]
    default_retention_ms: i64,

    /// Principals allowed everything without consulting an ACL, comma separated, e.g. "User:admin,User:ops". Only meaningful with --authentication; without at least one, a cluster with no ACLs can never be given any.
    #[arg(long, env = "SUPER_USERS", value_delimiter = ',')]
    super_users: Vec<String>,

    /// Default produce bytes/second for a principal the cluster's quotas do not name. Only meaningful with --authentication; AlterClientQuotas overrides it.
    #[arg(long, env = "QUOTA_PRODUCER_BYTE_RATE", value_parser = parse_rate)]
    quota_producer_byte_rate: Option<f64>,

    /// Default fetch bytes/second for a principal the cluster's quotas do not name. Only meaningful with --authentication; AlterClientQuotas overrides it.
    #[arg(long, env = "QUOTA_CONSUMER_BYTE_RATE", value_parser = parse_rate)]
    quota_consumer_byte_rate: Option<f64>,

    /// Default requests/second for a principal the cluster's quotas do not name. Only meaningful with --authentication; AlterClientQuotas overrides it.
    #[arg(long, env = "QUOTA_REQUEST_RATE", value_parser = parse_rate)]
    quota_request_rate: Option<f64>,

    /// How many replicas a configured quota is shared between. 1 (the default) enforces each limit on every replica, as Apache Kafka does; higher reads a limit as fleet-wide and divides it, which is approximate while the fleet is scaling.
    #[arg(long, env = "QUOTA_FLEET_SIZE", default_value_t = 1)]
    quota_fleet_size: u32,

    /// Largest request frame this broker will read, Kafka's `socket.request.max.bytes`. Accepts a size in the IEC units the storage keys use (100M is 100MiB, 8m is 8MiB), or 0/unlimited to read whatever a client announces. Must be at least the engine's `message_max_bytes`, or a legitimate oversized produce has its connection closed instead of being answered.
    #[arg(long, env = "SOCKET_REQUEST_MAX_BYTES", value_parser = parse_frame_size, default_value_t = SOCKET_REQUEST_MAX_BYTES)]
    socket_request_max_bytes: usize,

    /// Requests one connection may have read and not yet answered, 1 to 10. A producer's requests (acks=1 or all) are read ahead, so they share a coalescing window; 1 turns that off. 5, the default, is the most an idempotent producer may have in flight; above it only a producer without idempotence (a snapshot producer, say) has more to send, and each slot holds a whole request in memory.
    #[arg(long, env = "PIPELINE_DEPTH", value_parser = clap::value_parser!(u8).range(1..=10), default_value_t = 5)]
    pipeline_depth: u8,

    /// Close a connection that has had no request in flight and nothing read for this many milliseconds, Kafka's `connections.max.idle.ms`. A long-poll Fetch or a produce waiting on its window is in flight, so it is never cut; a client simply reconnects. 0 never closes an idle connection.
    #[arg(long, env = "CONNECTIONS_MAX_IDLE_MS", default_value_t = 600_000)]
    connections_max_idle_ms: u64,

    /// Seconds of silence before TCP keepalive probes a client connection, so a client that vanished without closing its socket is reaped. 0 turns keepalive off.
    #[arg(long, env = "TCP_KEEPALIVE_SECS", value_parser = clap::value_parser!(u64).range(0..=32767), default_value_t = 60)]
    tcp_keepalive_secs: u64,

    /// Seconds between unanswered TCP keepalive probes.
    #[arg(long, env = "TCP_KEEPALIVE_INTERVAL_SECS", value_parser = clap::value_parser!(u64).range(1..=32767), default_value_t = 10)]
    tcp_keepalive_interval_secs: u64,

    /// Unanswered TCP keepalive probes before the connection is reset.
    #[arg(long, env = "TCP_KEEPALIVE_RETRIES", value_parser = clap::value_parser!(u32).range(1..=127), default_value_t = 3)]
    tcp_keepalive_retries: u32,

    /// The session a `group.protocol=consumer` member is held to, Kafka's `group.consumer.session.timeout.ms`. A member silent for longer is fenced and its partitions handed on.
    #[arg(long, env = "GROUP_CONSUMER_SESSION_TIMEOUT_MS", value_parser = clap::value_parser!(i32).range(1..), default_value_t = CONSUMER_SESSION_TIMEOUT_MS)]
    group_consumer_session_timeout_ms: i32,

    /// How often a `group.protocol=consumer` member is told to heartbeat, Kafka's `group.consumer.heartbeat.interval.ms`. Must be less than the session timeout.
    #[arg(long, env = "GROUP_CONSUMER_HEARTBEAT_INTERVAL_MS", value_parser = clap::value_parser!(i32).range(1..), default_value_t = CONSUMER_HEARTBEAT_INTERVAL_MS)]
    group_consumer_heartbeat_interval_ms: i32,

    /// The most members a `group.protocol=consumer` group admits, Kafka's `group.consumer.max.size`; a member joining past it is refused with GROUP_MAX_SIZE_REACHED. 0, the default, is unbounded.
    #[arg(long, env = "GROUP_CONSUMER_MAX_SIZE", default_value_t = 0)]
    group_consumer_max_size: u32,

    /// Whether a running classic group may become a `group.protocol=consumer` group, Kafka's `group.consumer.migration.policy`. `upgrade`, the default, converts it when its first member comes back speaking the consumer protocol, so a rolling restart adopts KIP-848 without stopping the group; `disabled` refuses that member until the classic members have all gone.
    #[arg(long, env = "GROUP_CONSUMER_MIGRATION_POLICY", value_enum, default_value_t = Migration::Upgrade)]
    group_consumer_migration_policy: Migration,

    /// Silent
    #[arg(long)]
    silent: bool,
}

/// `--group-consumer-migration-policy` (#626). Kafka's `downgrade` and
/// `bidirectional` are not offered: a consumer group serves classic members
/// already, so going back member by member needs no conversion.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, clap::ValueEnum)]
enum Migration {
    Disabled,
    #[default]
    Upgrade,
}

impl From<Migration> for MigrationPolicy {
    fn from(value: Migration) -> Self {
        match value {
            Migration::Disabled => Self::Disabled,
            Migration::Upgrade => Self::Upgrade,
        }
    }
}

impl Arg {
    /// Zero is the CLI's way of saying "never"; the service layer says it with
    /// `None`, as it does for the frame cap.
    fn connections_max_idle(&self) -> Option<Duration> {
        (self.connections_max_idle_ms > 0)
            .then(|| Duration::from_millis(self.connections_max_idle_ms))
    }

    /// The consumer-protocol group policy (#628), refusing a heartbeat interval
    /// a member could not keep its session alive with.
    fn consumer_group_config(&self) -> Result<ConsumerGroupConfig> {
        if self.group_consumer_heartbeat_interval_ms >= self.group_consumer_session_timeout_ms {
            return Err(Error::Box(
                format!(
                    "--group-consumer-heartbeat-interval-ms ({}) must be less than --group-consumer-session-timeout-ms ({})",
                    self.group_consumer_heartbeat_interval_ms,
                    self.group_consumer_session_timeout_ms
                )
                .into(),
            ));
        }

        Ok(ConsumerGroupConfig {
            session_timeout_ms: self.group_consumer_session_timeout_ms,
            heartbeat_interval_ms: self.group_consumer_heartbeat_interval_ms,
            max_size: (self.group_consumer_max_size > 0)
                .then(|| usize::try_from(self.group_consumer_max_size).unwrap_or(usize::MAX)),
            migration: self.group_consumer_migration_policy.into(),
        })
    }

    /// `None` when `--tcp-keepalive-secs` is zero.
    fn keepalive(&self) -> Option<Keepalive> {
        (self.tcp_keepalive_secs > 0).then(|| Keepalive {
            time: Duration::from_secs(self.tcp_keepalive_secs),
            interval: Duration::from_secs(self.tcp_keepalive_interval_secs),
            retries: self.tcp_keepalive_retries,
        })
    }
}

/// Parse the frame cap: a size, or an explicit request for none.
///
/// `0` and `unlimited` both mean "read whatever a client announces", which is
/// what this broker did unconditionally before #477 — kept reachable, because an
/// operator turning a limit off deliberately is not the same thing as a limit
/// that was never armed, and only one of those is a decision somebody made.
/// Zero rather than `None` because clap's derive owns `Option<T>` and will not
/// take a parser that produces one; it becomes the `None` the service layer wants
/// at the point the builder is called.
///
/// Rejected at parse time rather than clamped, for the reason `parse_rate` gives
/// just below: a size limit that silently became something else is worse than one
/// that was refused at startup.
fn parse_frame_size(value: &str) -> Result<usize, String> {
    let value = value.trim();

    if value.eq_ignore_ascii_case("unlimited") {
        return Ok(0);
    }

    human_units::Size::from_str(value)
        .map_err(|err| err.to_string())
        .and_then(|size| usize::try_from(size.0).map_err(|err| err.to_string()))
}

/// Parse a quota rate: a non-negative, finite number.
///
/// Rejected at parse time rather than clamped later, because a broker started
/// with `--quota-producer-byte-rate=-1` meaning "unlimited" and getting
/// "nothing at all" is a fleet that refuses every produce, and finding that out
/// from a throttle is much later than finding it out from `--help`. Leave the
/// option off for unlimited.
fn parse_rate(value: &str) -> Result<f64, String> {
    value
        .trim()
        .parse::<f64>()
        .map_err(|err| err.to_string())
        .and_then(|rate| {
            if rate.is_finite() && rate >= 0.0 {
                Ok(rate)
            } else {
                Err(format!(
                    "{rate} is not a rate; omit the option for no limit"
                ))
            }
        })
}

/// Parse `DEFAULT_RETENTION` into a `retention.ms` value.
///
/// `retention.ms=-1` is the engine's only spelling of retain-forever — both expiry
/// paths map a negative value to "never" — but the argument used to parse through
/// `humantime` into a `Duration`, which cannot be negative, so a deployment whose
/// intent is "keep everything unless told otherwise" had no broker-level way to say
/// so (#224). Clearing `DEFAULT_CLEANUP_POLICY` does not help either: the engine
/// reads an absent `cleanup.policy` as Kafka's `delete` and applies the 7-day
/// fallback (#223).
///
/// Durations keep their `humantime` grammar. `-1`, `infinite` and `forever` are
/// accepted as the retain-forever forms; `-1` because it is what the topic config
/// itself uses, the words because that is what an operator reaches for.
fn parse_retention_ms(value: &str) -> Result<i64, String> {
    const FOREVER: i64 = -1;

    match value.trim() {
        "-1" | "infinite" | "forever" => Ok(FOREVER),

        duration => humantime::parse_duration(duration)
            .map_err(|err| format!("{err} (or use -1/infinite/forever to retain forever)"))
            .and_then(|duration| {
                i64::try_from(duration.as_millis()).map_err(|_| {
                    format!("{duration:?} does not fit in retention.ms; use -1 to retain forever")
                })
            }),
    }
}

fn load_certs(filename: &Path) -> Result<Vec<CertificateDer<'static>>> {
    let chain = CertificateDer::pem_file_iter(filename)?;
    let loaded: Result<Vec<_>, rustls::pki_types::pem::Error> = chain.collect();
    Ok(loaded?)
}

fn load_private_key(filename: &Path) -> Result<PrivateKeyDer<'static>> {
    let key = PrivateKeyDer::from_pem_file(filename)?;
    Ok(key)
}

fn server_config(certs: &Path, private_key: &Path) -> Result<ServerConfig> {
    let chain = load_certs(certs)?;
    let key = load_private_key(private_key)?;
    let unauthenticated = ServerConfig::builder().with_no_client_auth();
    Ok(unauthenticated.with_single_cert(chain, key)?)
}

fn redact_password(mut url: Url) -> Url {
    if url.password().is_some() {
        let _ignored = url.set_password(None);
    }
    url
}

impl Arg {
    /// The cluster id this was parsed with, for the flattening assertion in
    /// `cli`'s tests: the fields are private to this module, and the parent
    /// cannot see them (#556).
    #[cfg(test)]
    pub(super) fn cluster_id(&self) -> &str {
        self.cluster_id.as_str()
    }

    /// Builds and then serves until cancelled. The build half is what the
    /// tests below drive; serving is `kodansu-broker`'s own suite, which has an
    /// accept loop to stop and a client to answer (#556).
    pub(super) async fn main(self) -> Result<ErrorCode> {
        let started = tokio::time::Instant::now();
        let broker = self.build().await?;
        let served = broker.main(started).await;
        match &served {
            Ok(result) => tracing::debug!(?result),
            Err(err) => tracing::debug!(?err),
        }
        served.map_err(Error::from)
    }

    async fn build(self) -> Result<Broker<Controller<ArcDynStorage>, ArcDynStorage>> {
        let connections_max_idle = self.connections_max_idle();
        let keepalive = self.keepalive();
        let consumer_group_config = self.consumer_group_config()?;
        let otlp = self.otlp_endpoint_url.map(EnvVarExp::into_inner);
        let (storage_engine, listener) = (
            self.storage_engine.into_inner(),
            self.listener_url.into_inner(),
        );
        let advertised_listener = self.advertised_listener_url.into_inner();

        // A cert that will not load fails startup. It used to end in `.ok()`,
        // which turned an unreadable file, a mismatched key or a malformed PEM
        // into `None` — and `None` is a plaintext broker on the port an operator
        // just configured for TLS (#358). The same class of defect as building
        // the acceptor and dropping it: configured, accepted, and inert.
        let pair = self.cert.as_deref().zip(self.key.as_deref());
        let tls = pair
            .map(|(certs, key)| server_config(certs, key))
            .transpose()?;

        let topic_defaults = TopicDefaults {
            cleanup_policy: Some(self.default_cleanup_policy.clone())
                .filter(|policy| !policy.is_empty()),
            retention_ms: self.default_retention_ms,
        };

        let broker = Broker::<Controller<ArcDynStorage>, ArcDynStorage>::builder().node_id(NODE_ID);
        let broker = broker
            .cluster_id(self.cluster_id)
            .incarnation_id(uuid::Uuid::now_v7());
        let broker = broker.advertised_listener(advertised_listener.clone());
        let broker = broker
            .otlp_endpoint_url(otlp)
            .storage(storage_engine.clone());
        let broker = broker
            .listener(listener.clone())
            .authentication(self.authentication);
        let broker = broker
            .tls_server_config(tls)
            .topic_defaults(topic_defaults)
            .super_users(self.super_users)
            .quota_defaults(QuotaLimits {
                producer_byte_rate: self.quota_producer_byte_rate,
                consumer_byte_rate: self.quota_consumer_byte_rate,
                request_rate: self.quota_request_rate,
            })
            .quota_fleet_size(self.quota_fleet_size)
            // Zero is the CLI's way of saying "no cap"; the service layer says
            // it with `None` (#477).
            .maximum_frame_size(
                (self.socket_request_max_bytes > 0).then_some(self.socket_request_max_bytes),
            )
            .pipeline_depth(usize::from(self.pipeline_depth))
            .connections_max_idle(connections_max_idle)
            .keepalive(keepalive)
            .consumer_group_config(consumer_group_config)
            .silent(self.silent);

        if !self.silent {
            let styles = Sheet::default();
            let out = Stream::Stdout;

            let role = "broker".if_supports_color(out, |text| text.style(styles.headline));
            let release = env!("CARGO_PKG_VERSION");
            let release = release.if_supports_color(out, |text| text.style(styles.version));
            println!("tansu {role} {release}");

            let bound = listener.if_supports_color(out, |text| text.style(styles.listener));
            let advertised = advertised_listener
                .if_supports_color(out, |text| text.style(styles.advertised_listener));
            println!("listening on: {bound} (advertised: {advertised})");

            let redacted = redact_password(storage_engine);
            let engine = redacted.if_supports_color(out, |text| text.style(styles.storage));
            let known = storage_engines();
            let known: Vec<_> = known
                .iter()
                .map(|engine| engine.if_supports_color(out, |text| text.style(styles.storage)))
                .collect();
            println!("storage: {engine} {known:?}");
        }

        let built = broker.build().await?;
        Ok(built)
    }
}

struct Sheet {
    advertised_listener: Style,
    headline: Style,
    listener: Style,
    storage: Style,
    version: Style,
}

impl Default for Sheet {
    fn default() -> Self {
        let emphasis = Style::new().magenta().bold();
        Self {
            headline: Style::new().green().bold(),
            advertised_listener: emphasis,
            listener: emphasis,
            storage: emphasis,
            version: emphasis,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::fs::write;

    use super::*;
    use crate::Error;
    use clap::CommandFactory as _;
    use kodansu_storage::DEFAULT_RETENTION_MS;
    use rcgen::{CertifiedKey, generate_simple_self_signed};
    use tempfile::tempdir;

    /// A broker started with no flag caps frames where the service layer says it
    /// does (#477). Asserted through clap rather than on the constant, because
    /// the bug this closes was never a wrong value — it was a default that was
    /// never applied.
    #[test]
    fn the_frame_cap_is_armed_by_default() {
        assert_eq!(
            SOCKET_REQUEST_MAX_BYTES,
            Arg::try_parse_from(["tansu"])
                .expect("no arguments")
                .socket_request_max_bytes,
        );
    }

    /// A broker started with no flag holds consumer-protocol groups to Kafka's
    /// defaults, and one asked for a heartbeat interval its members could not
    /// keep their session alive with refuses to start (#628).
    #[test]
    fn the_consumer_group_policy_defaults_to_kafkas() {
        let config = |args: &[&str]| {
            Arg::try_parse_from(args)
                .map_err(|error| Error::Box(error.into()))
                .and_then(|arg| arg.consumer_group_config())
        };

        let defaults = config(&["tansu"]).expect("defaults");
        assert_eq!(ConsumerGroupConfig::default(), defaults);
        assert_eq!(45_000, defaults.session_timeout_ms);
        assert_eq!(None, defaults.max_size);
        assert_eq!(MigrationPolicy::Upgrade, defaults.migration);

        assert_eq!(
            Some(MigrationPolicy::Disabled),
            config(&["tansu", "--group-consumer-migration-policy", "disabled"])
                .ok()
                .map(|config| config.migration)
        );

        assert_eq!(
            Some(Some(200)),
            config(&["tansu", "--group-consumer-max-size", "200"])
                .ok()
                .map(|config| config.max_size)
        );

        assert!(
            config(&[
                "tansu",
                "--group-consumer-session-timeout-ms",
                "5000",
                "--group-consumer-heartbeat-interval-ms",
                "5000",
            ])
            .is_err()
        );
    }

    /// A broker started with no flag pipelines as deep as an idempotent producer
    /// can send, the flag goes as far as the connection loop's ceiling, and
    /// refuses what the loop would only clamp (#588): an operator asking for 0
    /// or 64 is told so, not quietly given 1 or 10.
    #[test]
    fn the_pipeline_depth_defaults_to_five_and_refuses_what_it_cannot_hold() {
        let depth = |args: &[&str]| Arg::try_parse_from(args).map(|arg| arg.pipeline_depth);

        assert_eq!(
            Some(kodansu_service::TcpContext::PIPELINE_DEPTH),
            depth(&["tansu"]).ok().map(usize::from)
        );
        assert_eq!(Some(1), depth(&["tansu", "--pipeline-depth", "1"]).ok());
        assert_eq!(
            Some(kodansu_service::TcpContext::MAXIMUM_PIPELINE_DEPTH),
            depth(&["tansu", "--pipeline-depth", "10"])
                .ok()
                .map(usize::from)
        );

        for refused in ["0", "11"] {
            assert!(
                depth(&["tansu", "--pipeline-depth", refused]).is_err(),
                "--pipeline-depth {refused} was accepted"
            );
        }
    }

    /// A broker started with no flag closes idle connections after Kafka's
    /// `connections.max.idle.ms` and probes silent ones with keepalive, both as
    /// the service layer defines them (#605); zero turns either off.
    #[test]
    fn idle_connections_are_reaped_by_default_and_can_be_kept() {
        let arg = |args: &[&str]| Arg::try_parse_from(args).expect("arguments");

        let default = arg(&["tansu"]);
        assert_eq!(
            Some(kodansu_broker::CONNECTIONS_MAX_IDLE),
            default.connections_max_idle()
        );
        assert_eq!(Some(Keepalive::default()), default.keepalive());

        let off = arg(&[
            "tansu",
            "--connections-max-idle-ms",
            "0",
            "--tcp-keepalive-secs",
            "0",
        ]);
        assert_eq!(None, off.connections_max_idle());
        assert_eq!(None, off.keepalive());

        let tuned = arg(&[
            "tansu",
            "--connections-max-idle-ms",
            "30000",
            "--tcp-keepalive-secs",
            "30",
            "--tcp-keepalive-interval-secs",
            "5",
            "--tcp-keepalive-retries",
            "4",
        ]);
        assert_eq!(Some(Duration::from_secs(30)), tuned.connections_max_idle());
        assert_eq!(
            Some(Keepalive {
                time: Duration::from_secs(30),
                interval: Duration::from_secs(5),
                retries: 4,
            }),
            tuned.keepalive()
        );

        assert!(Arg::try_parse_from(["tansu", "--tcp-keepalive-retries", "0"]).is_err());
        assert!(Arg::try_parse_from(["tansu", "--tcp-keepalive-interval-secs", "0"]).is_err());
    }

    /// `0` and `unlimited` are how an operator turns the cap off *on purpose* —
    /// which is the state every deployment was in by accident until #477, and
    /// keeping the distinction is the point.
    #[test]
    fn the_frame_cap_can_be_turned_off_deliberately() {
        assert_eq!(Ok(0), parse_frame_size("0"));
        assert_eq!(Ok(0), parse_frame_size("unlimited"));
        assert_eq!(Ok(0), parse_frame_size(" UNLIMITED "));

        // A size parses in the IEC idiom the storage keys already use, and as a
        // plain byte count.
        assert_eq!(Ok(8 * 1024 * 1024), parse_frame_size("8m"));
        assert_eq!(Ok(100 * 1024 * 1024), parse_frame_size("100M"));
        assert_eq!(Ok(104_857_600), parse_frame_size("104857600"));

        // A value that is not a size is refused at startup rather than silently
        // becoming something else. `1MiB` is in here deliberately: it is the
        // spelling `message_max_bytes`' own doc comment used to suggest, and it
        // does not parse.
        assert!(parse_frame_size("plenty").is_err());
        assert!(parse_frame_size("-1").is_err());
        assert!(parse_frame_size("1MiB").is_err());
    }

    /// #360's acceptance criterion, as a test: **no configuration option
    /// mentions a peer, a pod IP, or a DNS name.**
    ///
    /// Consumer group coordination used to need stable pod identity, a
    /// headless-Service hostname, pod-to-pod addressability and a second
    /// listener — the four things an autoscaled fleet has least of, and the
    /// reason a replica could not be added or removed on demand. Deleting the
    /// machinery is what removed them; this is what stops one coming back
    /// without the argument being made again.
    #[test]
    fn no_option_asks_the_operator_where_the_other_replicas_are() {
        const FORBIDDEN: [&str; 4] = ["peer", "pod-ip", "pod_ip", "internal-listener"];

        let command = Arg::command();
        let command = command.get_arguments().filter_map(|argument| {
            argument
                .get_long()
                .map(ToOwned::to_owned)
                .into_iter()
                .chain(
                    argument
                        .get_env()
                        .map(|env| env.to_string_lossy().into_owned()),
                )
                .find(|name| {
                    let name = name.to_lowercase();
                    FORBIDDEN.iter().any(|forbidden| name.contains(forbidden))
                })
        });

        assert_eq!(
            Vec::<String>::new(),
            command.collect::<Vec<_>>(),
            "a replica must not have to be told about its peers",
        );
    }

    /// A quota rate is a rate. `-1` is a spelling of "unlimited" an operator
    /// will reach for from `retention.ms` next door, and it must not be taken
    /// as a limit of nothing — which would refuse every produce on the fleet.
    #[test]
    fn a_quota_rate_is_non_negative_and_finite() {
        assert_eq!(Ok(1024.0), parse_rate("1024"));
        assert_eq!(Ok(0.5), parse_rate("0.5"));
        assert_eq!(Ok(0.0), parse_rate("0"));
        assert_eq!(Ok(1024.0), parse_rate("  1024 "));

        assert!(parse_rate("-1").is_err());
        assert!(parse_rate("inf").is_err());
        assert!(parse_rate("NaN").is_err());
        assert!(parse_rate("lots").is_err());
    }

    /// `--quota-fleet-size` declares how *many* replicas there are, never where
    /// any of them is (#384 against #360).
    ///
    /// The forbidden-option test above covers the naming; this covers the
    /// shape. A count takes one number and cannot become a list, which is the
    /// difference between "the fleet is this big" and a peer set arriving by
    /// the back door.
    #[test]
    fn the_fleet_size_is_a_count_and_not_a_peer_set() {
        let command = Arg::command();

        let fleet_size = command
            .get_arguments()
            .find(|argument| argument.get_long() == Some("quota-fleet-size"))
            .expect("--quota-fleet-size");

        assert_eq!(
            None,
            fleet_size.get_value_delimiter(),
            "a fleet size is one number, not a comma-separated list of replicas",
        );

        // And it parses as one — `--super-users` next door is the delimited
        // option this must not become.
        assert_eq!(
            4,
            Arg::try_parse_from(["tansu", "--quota-fleet-size", "4"])
                .expect("--quota-fleet-size 4")
                .quota_fleet_size,
        );

        assert!(
            Arg::try_parse_from(["tansu", "--quota-fleet-size", "4,5"]).is_err(),
            "a list of replicas must not parse",
        );
    }

    #[test]
    fn retention_accepts_the_humantime_grammar() {
        assert_eq!(Ok(604_800_000), parse_retention_ms("7days"));
        assert_eq!(Ok(43_200_000), parse_retention_ms("12h"));
        assert_eq!(Ok(1_000), parse_retention_ms("1s"));
        assert_eq!(Ok(0), parse_retention_ms("0s"));
    }

    #[test]
    fn retention_accepts_every_retain_forever_spelling() {
        // `-1` is what the topic config itself uses; the words are what an
        // operator reaches for. All three must reach the engine as -1, which is
        // the ONLY value both expiry paths read as "never".
        for spelling in ["-1", "infinite", "forever"] {
            assert_eq!(
                Ok(-1),
                parse_retention_ms(spelling),
                "{spelling} must mean retain forever"
            );
        }
    }

    #[test]
    fn retention_tolerates_surrounding_whitespace() {
        // These arrive through an env var in a Helm values file, where a stray
        // space is easy and silent.
        assert_eq!(Ok(-1), parse_retention_ms("  -1  "));
        assert_eq!(Ok(-1), parse_retention_ms(" forever"));
    }

    #[test]
    fn retention_rejects_nonsense_and_says_how_to_retain_forever() {
        let err = parse_retention_ms("banana").expect_err("not a duration");
        assert!(
            err.contains("-1/infinite/forever"),
            "the error must point at the retain-forever forms, got {err:?}"
        );

        // A negative that is not -1 is not a duration either, and must not be
        // silently rounded into retain-forever.
        assert!(parse_retention_ms("-2").is_err());
        assert!(parse_retention_ms("-1s").is_err());
    }

    #[test]
    fn retention_defaults_to_the_kafka_default() {
        // The clap `default_value` is the string "7days"; pin that it resolves to
        // the same constant the storage layer would have used.
        assert_eq!(Ok(DEFAULT_RETENTION_MS), parse_retention_ms("7days"));
    }
    /// A throwaway certificate and key on disk, in the PEM form the two
    /// arguments take. Generated per test rather than checked in, as
    /// `kodansu-broker`'s TLS suite does: no key material in the tree and
    /// nothing to expire.
    fn pem(dir: &Path) -> Result<(PathBuf, PathBuf)> {
        let CertifiedKey { cert, signing_key } =
            generate_simple_self_signed(vec![String::from("tansu.test")])
                .map_err(|error| Error::Box(Box::new(error)))?;

        let certs = dir.join("cert.pem");
        let key = dir.join("key.pem");

        write(&certs, cert.pem()).map_err(|error| Error::Box(Box::new(error)))?;
        write(&key, signing_key.serialize_pem()).map_err(|error| Error::Box(Box::new(error)))?;

        Ok((certs, key))
    }

    /// A password in a storage URL is printed at startup, into whatever
    /// collects the broker's stdout. Redacted there, and the rest of the URL
    /// left intact, because the line exists to tell an operator which store
    /// this replica is on.
    #[test]
    fn the_storage_url_is_printed_without_its_password() -> Result<()> {
        assert_eq!(
            Url::parse("s3://someone@localhost:9000/tansu")?,
            redact_password(Url::parse("s3://someone:hunter2@localhost:9000/tansu")?)
        );

        assert_eq!(
            Url::parse("memory://tansu/")?,
            redact_password(Url::parse("memory://tansu/")?)
        );

        Ok(())
    }

    /// #358's defect, at the argument layer: `--cert` and `--key` each
    /// `requires` the other, so a half-configured pair is refused at parse
    /// time rather than becoming a plaintext listener on the port an operator
    /// just configured for TLS.
    #[test]
    fn a_half_configured_tls_pair_does_not_parse() {
        assert!(Arg::try_parse_from(["tansu", "--cert", "cert.pem"]).is_err());
        assert!(Arg::try_parse_from(["tansu", "--key", "key.pem"]).is_err());
        assert!(Arg::try_parse_from(["tansu", "--cert", "cert.pem", "--key", "key.pem"]).is_ok());
    }

    /// The other half of #358: the pair is loaded, not merely accepted. A
    /// chain and key that belong together become a server configuration.
    #[test]
    fn a_matching_certificate_and_key_load() -> Result<()> {
        let dir = tempdir().map_err(|error| Error::Box(Box::new(error)))?;
        let (certs, key) = pem(dir.path())?;

        assert_eq!(1, load_certs(&certs)?.len());
        assert!(server_config(&certs, &key).is_ok());

        Ok(())
    }

    /// And the failure is a failure. This used to end in `.ok()`, which turned
    /// an unreadable file, a malformed PEM or a mismatched key into `None` —
    /// and `None` is a plaintext broker (#358). Each of the three is asserted
    /// separately because `.ok()` swallowed all three alike.
    #[test]
    fn a_certificate_that_will_not_load_fails_startup() -> Result<()> {
        let dir = tempdir().map_err(|error| Error::Box(Box::new(error)))?;
        let (certs, key) = pem(dir.path())?;

        let missing = dir.path().join("absent.pem");
        assert!(load_certs(&missing).is_err());
        assert!(load_private_key(&missing).is_err());

        let malformed = dir.path().join("malformed.pem");
        write(&malformed, "-----BEGIN CERTIFICATE-----\nnot base64\n")
            .map_err(|error| Error::Box(Box::new(error)))?;
        assert!(load_certs(&malformed).is_err());

        let other = tempdir().map_err(|error| Error::Box(Box::new(error)))?;
        let (_, unrelated) = pem(other.path())?;
        assert!(
            server_config(&certs, &unrelated).is_err(),
            "a key that does not match the chain is not a TLS listener"
        );

        assert!(load_private_key(&key).is_ok());

        Ok(())
    }

    /// The arguments reach a built broker. Nothing binds here — `build` stops
    /// short of `listen` — so this is the parse-to-broker wiring on its own,
    /// which is the part that has no other test and every argument runs
    /// through.
    ///
    /// Gated: without the object store there is no engine at all, and
    /// `memory://` is `UnsupportedStorageUrl` rather than a broker.
    #[cfg(feature = "dynostore")]
    #[tokio::test]
    async fn the_arguments_build_a_broker() -> Result<()> {
        _ = Arg::try_parse_from([
            "tansu",
            "--storage-engine",
            "memory://tansu/",
            "--listener-url",
            "tcp://0.0.0.0:0",
            "--authentication",
            "--super-users",
            "User:admin,User:ops",
            "--quota-producer-byte-rate",
            "1024",
            "--quota-consumer-byte-rate",
            "2048",
            "--quota-request-rate",
            "8",
            "--quota-fleet-size",
            "4",
            "--default-retention-ms",
            "forever",
            "--socket-request-max-bytes",
            "unlimited",
        ])
        .expect("every argument")
        .build()
        .await?;

        Ok(())
    }

    /// `--silent` is the only difference between the two paths through
    /// `build`, and the startup banner is what it silences. Both are built so
    /// that neither arm can rot. Gated for the reason above.
    #[cfg(feature = "dynostore")]
    #[tokio::test]
    async fn a_silent_broker_builds_the_same_way() -> Result<()> {
        for extra in [&[][..], &["--silent"][..]] {
            _ = Arg::try_parse_from(
                ["tansu", "--storage-engine", "memory://tansu/"]
                    .into_iter()
                    .chain(extra.iter().copied()),
            )
            .expect("--storage-engine memory://tansu/")
            .build()
            .await?;
        }

        Ok(())
    }

    /// An empty `--default-cleanup-policy` stores no policy at all, which is
    /// not the same as storing `delete` — the engine reads an absent policy as
    /// `delete` anyway, so this is about what the topic document holds (#223).
    #[test]
    fn an_empty_default_cleanup_policy_stores_none() {
        assert_eq!(
            "",
            Arg::try_parse_from(["tansu", "--default-cleanup-policy", ""])
                .expect("empty policy")
                .default_cleanup_policy
        );

        assert_eq!(
            DEFAULT_CLEANUP_POLICY,
            Arg::try_parse_from(["tansu"])
                .expect("no arguments")
                .default_cleanup_policy
        );
    }

    /// `--super-users` is the delimited option `--quota-fleet-size` must not
    /// become, and its splitting is what makes a comma-separated list from a
    /// Helm value work.
    #[test]
    fn the_super_users_are_a_list() {
        assert_eq!(
            vec![String::from("User:admin"), String::from("User:ops")],
            Arg::try_parse_from(["tansu", "--super-users", "User:admin,User:ops"])
                .expect("--super-users")
                .super_users
        );

        assert_eq!(
            Vec::<String>::new(),
            Arg::try_parse_from(["tansu"])
                .expect("no arguments")
                .super_users
        );
    }

    /// A duration that does not fit in `retention.ms` is refused rather than
    /// wrapping into a negative — which is the one value both expiry paths
    /// read as "retain forever", so an overflow would silently turn a very
    /// long retention into an infinite one.
    #[test]
    fn a_retention_that_does_not_fit_is_refused() {
        let err = parse_retention_ms("300000000years").expect_err("does not fit");

        assert!(err.contains("does not fit in retention.ms"), "{err}");
    }

    /// A storage URL naming no engine fails startup, as `kodansu_broker::Error`
    /// — the conversion that carries a broker failure out of `build` and into
    /// the CLI's own error type.
    #[tokio::test]
    async fn an_unsupported_storage_url_fails_startup() {
        let error = Arg::try_parse_from(["tansu", "--storage-engine", "postgres://tansu/"])
            .expect("--storage-engine postgres://tansu/")
            .build()
            .await
            .expect_err("postgres:// is not an engine");

        assert!(
            matches!(error, Error::Server(_)),
            "the broker's own error, not a box: {error:?}"
        );
        assert!(
            format!("{error}").contains("UnsupportedStorageUrl"),
            "the error must name the URL as the problem: {error}"
        );
    }
}
