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

//! Captures request and response frames off a real Apache Kafka broker and
//! writes them as the hex tables `kodansu-sans-io/tests/golden.rs` round trips.
//!
//! ```shell
//! just capture-wire
//! ```
//!
//! It starts `apache/kafka` in Docker, puts a TCP proxy between that broker and
//! Kafka's own command line clients (run inside the same container), and
//! records every frame that crosses it, split on the 4-byte length prefix and
//! paired by correlation id. Docker is the only thing it needs; the fixtures it
//! writes are static, and no test reads anything but them.
//!
//! A client speaks the highest version both ends advertise, so a plain run
//! captures one version per API. To reach the others, the proxy rewrites the
//! broker's `ApiVersions` answer, capping the APIs a script is for at a level,
//! and the scripts run once per level, from 0 up. The bytes recorded are the
//! broker's own, before the cap: only the client sees the rewrite.
//!
//! A version no client script reaches, at any level, is then *synthesized*:
//! the nearest captured request of the same API is decoded, re-encoded at the
//! missing version and sent straight to the broker. The response is still
//! Kafka's, the request is this crate's encoding of a real one, and the
//! fixture file says which of the two each entry is.
//!
//! One image does not serve every version: `--image` picks another, and
//! `--merge` keeps the entries a file already has for the versions this run
//! did not capture, which is how the recipe adds 4.x's to 3.9's.
//!
//! Only the standard library and this crate, so `--all-targets` builds it
//! with nothing the library does not already depend on.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::error::Error;
use std::fmt::Write as _;
use std::io::{ErrorKind, Read, Write};
use std::net::{Shutdown, TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::{Arc, Mutex, PoisonError};
use std::thread;
use std::time::{Duration, Instant};

use kodansu_sans_io::add_partitions_to_txn_request::AddPartitionsToTxnTransaction;
use kodansu_sans_io::{AddPartitionsToTxnRequest, ApiVersionsResponse, Body};
use kodansu_sans_io::{Frame, Header, RootMessageMeta};

type Outcome<T> = Result<T, Box<dyn Error + Send + Sync>>;

/// The image captured against unless `--image` says otherwise. 3.9 is the last
/// line that still serves the oldest versions the message descriptors in
/// `message/` declare; 4.0 dropped them (KIP-896).
const IMAGE: &str = "apache/kafka:3.9.1";

const CONTAINER: &str = "tansu-wire-capture";

/// Host ports: the proxy listens on the first of each pair and forwards to the
/// second, which Docker publishes from the broker.
const PLAIN: (u16, u16) = (47092, 47192);
const SASL: (u16, u16) = (47095, 47195);

/// A frame larger than this is kept only when nothing smaller was captured for
/// its API and version: the fixture is a test input, not a corpus.
const CAP: usize = 8192;

/// The lowest version of each API captured at all. Produce below v3 and Fetch
/// below v4 carry a pre-v2 MessageSet, which this crate does not decode and the
/// broker does not advertise (`kodansu-service/src/api.rs`).
const RECORD_FORMAT: &[(i16, i16)] = &[(0, 3), (1, 4)];

/// The lowest version each API is capped to, on top of [`RECORD_FORMAT`]. The
/// Java client refuses `Metadata` v0. `SaslHandshake` v0 sends the SASL tokens
/// that follow unframed, which the proxy cannot split; it is synthesized.
const CLIENT: &[(i16, i16)] = &[(3, 1), (17, 1)];

/// `low`, raised to the floor `floors` gives `api_key`.
fn floored(floors: &[&[(i16, i16)]], api_key: i16, low: i16) -> i16 {
    let raised = floors.iter().copied().flatten();
    let raised = raised.filter(|(key, _)| *key == api_key);
    raised.fold(low, |low, (_, floor)| low.max(*floor))
}

/// One captured exchange.
#[derive(Clone, Debug)]
struct Exchange {
    request: Vec<u8>,
    response: Vec<u8>,
    client: String,
    synthesized: bool,
}

/// What the proxy has seen, shared between its connection threads.
#[derive(Default)]
struct Recorder {
    image: String,
    keys: BTreeSet<i16>,
    merge: bool,
    cap: Mutex<Option<(i16, &'static [i16])>>,
    advertised: Mutex<BTreeMap<i16, (i16, i16)>>,
    exchanges: Mutex<BTreeMap<(i16, i16), Exchange>>,
}

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

impl Recorder {
    /// Keeps the larger of two exchanges for the same API and version, as long
    /// as neither frame is over [`CAP`]; over it, the smaller.
    fn offer(&self, key: (i16, i16), exchange: Exchange) {
        let size = |e: &Exchange| e.request.len() + e.response.len();
        let fits = |e: &Exchange| e.request.len() <= CAP && e.response.len() <= CAP;
        let mut exchanges = lock(&self.exchanges);
        let replace = exchanges
            .get(&key)
            .is_none_or(|kept| match (fits(kept), fits(&exchange)) {
                (true, true) => size(&exchange) > size(kept),
                (false, false) => size(&exchange) < size(kept),
                (kept_fits, _) => !kept_fits,
            });
        if replace {
            _ = exchanges.insert(key, exchange);
        }
    }

    fn has(&self, key: (i16, i16)) -> bool {
        lock(&self.exchanges).contains_key(&key)
    }

    /// The version a client lands on for `api_key` while the cap is `level`.
    fn capped(&self, api_key: i16, level: i16) -> Option<i16> {
        let (low, high) = *lock(&self.advertised).get(&api_key)?;
        let floor = floored(&[RECORD_FORMAT, CLIENT], api_key, low);
        Some(level.clamp(floor, high.max(floor)))
    }
}

fn read_frame(stream: &mut TcpStream) -> std::io::Result<Vec<u8>> {
    let mut size = [0u8; 4];
    stream.read_exact(&mut size)?;
    let length = usize::try_from(i32::from_be_bytes(size)).map_err(std::io::Error::other)?;
    let mut frame = size.to_vec();
    frame.resize(4 + length, 0);
    stream.read_exact(&mut frame[4..])?;
    Ok(frame)
}

/// The API key, version, correlation id and client id of a request frame.
fn request_header(frame: &[u8]) -> Option<(i16, i16, i32, String)> {
    let field = |at: usize, n: usize| frame.get(at..at + n);
    let api_key = i16::from_be_bytes(field(4, 2)?.try_into().ok()?);
    let api_version = i16::from_be_bytes(field(6, 2)?.try_into().ok()?);
    let correlation = i32::from_be_bytes(field(8, 4)?.try_into().ok()?);
    let length = i16::from_be_bytes(field(12, 2)?.try_into().ok()?);
    let client = usize::try_from(length)
        .ok()
        .and_then(|n| field(14, n))
        .map(|id| String::from_utf8_lossy(id).into_owned())
        .unwrap_or_default();
    Some((api_key, api_version, correlation, client))
}

fn response_correlation(frame: &[u8]) -> Option<i32> {
    Some(i32::from_be_bytes(frame.get(4..8)?.try_into().ok()?))
}

/// The broker's `ApiVersions` answer with the APIs under the recorder's cap
/// capped, and the uncapped ranges remembered on the way through.
fn rewrite_api_versions(recorder: &Recorder, frame: &[u8], version: i16) -> Outcome<Vec<u8>> {
    let decoded = Frame::response_from_bytes(frame, 18, version)?;
    let mut body = ApiVersionsResponse::try_from(decoded.body)?;
    let cap = *lock(&recorder.cap);
    for api in body.api_keys.iter_mut().flatten() {
        _ = lock(&recorder.advertised).insert(api.api_key, (api.min_version, api.max_version));
        let capped = cap
            .filter(|(_, keys)| keys.contains(&api.api_key))
            .and_then(|(level, _)| recorder.capped(api.api_key, level));
        if let Some(capped) = capped {
            api.max_version = capped;
        }
    }
    let rewritten = Frame::response(decoded.header, body.into(), 18, version)?;
    Ok(rewritten.to_vec())
}

type Pending = Arc<Mutex<HashMap<i32, (i16, i16, Vec<u8>, String)>>>;

/// Client to broker: forwards each request and remembers it by correlation id.
fn upstream(mut client: TcpStream, mut broker: TcpStream, pending: &Pending) {
    while let Ok(frame) = read_frame(&mut client) {
        if let Some((key, version, correlation, id)) = request_header(&frame) {
            _ = lock(pending).insert(correlation, (key, version, frame.clone(), id));
        }
        if broker.write_all(&frame).is_err() {
            break;
        }
    }
    _ = broker.shutdown(Shutdown::Both);
}

/// Broker to client: records each response against its request.
fn downstream(
    mut broker: TcpStream,
    mut client: TcpStream,
    pending: &Pending,
    recorder: &Recorder,
) {
    while let Ok(frame) = read_frame(&mut broker) {
        let request = response_correlation(&frame).and_then(|c| lock(pending).remove(&c));
        let mut forward = frame.clone();
        if let Some((key, version, request, client)) = request {
            if key == 18 {
                match rewrite_api_versions(recorder, &frame, version) {
                    Ok(rewritten) => forward = rewritten,
                    Err(error) => eprintln!("ApiVersions v{version} left as is: {error}"),
                }
            }
            let exchange = Exchange {
                request,
                response: frame,
                client,
                synthesized: false,
            };
            recorder.offer((key, version), exchange);
        }
        if client.write_all(&forward).is_err() {
            break;
        }
    }
    _ = client.shutdown(Shutdown::Both);
}

/// Listens on every interface, as Docker on Linux reaches the host through its
/// bridge; but binds loopback first, because Docker Desktop reaches the host's
/// loopback, where a port another process holds would take the clients.
fn proxy(listen: u16, target: u16, recorder: Arc<Recorder>) -> Outcome<()> {
    drop(TcpListener::bind(("127.0.0.1", listen))?);
    let listener = TcpListener::bind(("0.0.0.0", listen))?;
    _ = thread::spawn(move || {
        for client in listener.incoming().flatten() {
            let Ok(broker) = TcpStream::connect(("127.0.0.1", target)) else {
                continue;
            };
            let pending = Pending::default();
            let (c, b) = (client.try_clone(), broker.try_clone());
            let (Ok(client_reader), Ok(broker_reader)) = (c, b) else {
                continue;
            };
            let up = Arc::clone(&pending);
            _ = thread::spawn(move || upstream(client_reader, broker, &up));
            let recorder = Arc::clone(&recorder);
            _ = thread::spawn(move || downstream(broker_reader, client, &pending, &recorder));
        }
    });
    Ok(())
}

fn docker(args: &[&str]) -> Outcome<bool> {
    let status = Command::new("docker")
        .args(args)
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()?;
    Ok(status.success())
}

/// Removes the broker container however the capture ends.
struct Broker;

impl Drop for Broker {
    fn drop(&mut self) {
        _ = docker(&["rm", "--force", CONTAINER]);
    }
}

fn start_broker(image: &str) -> Outcome<Broker> {
    _ = docker(&["rm", "--force", CONTAINER]);
    let plain = format!("{}:9092", PLAIN.1);
    let sasl = format!("{}:9095", SASL.1);
    let advertised = format!(
        "KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://host.docker.internal:{},\
         SASL_PLAINTEXT://host.docker.internal:{},INTERNAL://localhost:9094",
        PLAIN.0, SASL.0
    );
    let environment = [
        "KAFKA_NODE_ID=1",
        "KAFKA_PROCESS_ROLES=broker,controller",
        "KAFKA_LISTENERS=PLAINTEXT://:9092,SASL_PLAINTEXT://:9095,INTERNAL://:9094,CONTROLLER://:9093",
        &advertised,
        "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=PLAINTEXT:PLAINTEXT,SASL_PLAINTEXT:SASL_PLAINTEXT,INTERNAL:PLAINTEXT,CONTROLLER:PLAINTEXT",
        "KAFKA_INTER_BROKER_LISTENER_NAME=INTERNAL",
        "KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER",
        "KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9093",
        "KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1",
        "KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1",
        "KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1",
        "KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0",
        "KAFKA_GROUP_COORDINATOR_REBALANCE_PROTOCOLS=classic,consumer",
        "KAFKA_SASL_ENABLED_MECHANISMS=PLAIN",
        "KAFKA_LISTENER_NAME_SASL__PLAINTEXT_PLAIN_SASL_JAAS_CONFIG=org.apache.kafka.common.security.plain.PlainLoginModule required user_capture=\"capture\";",
        "KAFKA_AUTHORIZER_CLASS_NAME=org.apache.kafka.metadata.authorizer.StandardAuthorizer",
        "KAFKA_ALLOW_EVERYONE_IF_NO_ACL_FOUND=true",
        "KAFKA_SUPER_USERS=User:ANONYMOUS;User:capture",
        "KAFKA_OPTS=-Dtansu.wire.capture=true",
    ];
    let mut args = vec!["run", "--detach", "--name", CONTAINER];
    args.extend(["--add-host", "host.docker.internal:host-gateway"]);
    args.extend(["--publish", &plain, "--publish", &sasl]);
    for variable in &environment {
        args.extend(["--env", variable]);
    }
    args.push(image);
    if !docker(&args)? {
        return Err(format!("docker could not start {image}").into());
    }
    let broker = Broker;

    let ready = "/opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9094 --list";
    let deadline = Instant::now() + Duration::from_secs(120);
    while !docker(&["exec", CONTAINER, "sh", "-c", ready])? {
        let running = ["inspect", "--format", "{{.State.Running}}", CONTAINER];
        let state = Command::new("docker").args(running).output()?.stdout;
        if !state.starts_with(b"true") {
            let logs = Command::new("docker").args(["logs", CONTAINER]).output()?;
            let tail = String::from_utf8_lossy(&logs.stdout).into_owned();
            return Err(format!("{image} exited before it was ready:\n{tail}").into());
        }
        if Instant::now() > deadline {
            return Err("the broker never answered on its internal listener".into());
        }
        thread::sleep(Duration::from_secs(1));
    }
    let sasl = "printf 'security.protocol=SASL_PLAINTEXT\\nsasl.mechanism=PLAIN\\n\
                sasl.jaas.config=org.apache.kafka.common.security.plain.PlainLoginModule \
                required username=\"capture\" password=\"capture\";\\n' > /tmp/sasl.properties";
    _ = docker(&["exec", CONTAINER, "sh", "-c", sasl])?;
    Ok(broker)
}

/// Whether a script runs at every level, or only while it can still reach a
/// version not yet captured.
#[derive(Clone, Copy, PartialEq)]
enum Run {
    /// Creates what later scripts read: run at every level, and run again
    /// uncapped if the cap made it fail.
    Always,
    Wanted,
}

/// A client script and the APIs it is capped for. `$B` is the plaintext
/// bootstrap, `$S` the SASL one, `$T` and `$G` a topic and a group unique to
/// the level, and `$K` Kafka's `bin`.
const SCRIPTS: &[(Run, &[i16], &str)] = &[
    (
        Run::Wanted,
        &[18, 3],
        "$K/kafka-broker-api-versions.sh --bootstrap-server $B",
    ),
    (
        Run::Always,
        &[19],
        "$K/kafka-topics.sh --bootstrap-server $B --create --topic $T --partitions 3 \
         --replication-factor 1 --config retention.ms=86400000",
    ),
    (
        Run::Always,
        &[19],
        "$K/kafka-topics.sh --bootstrap-server $B --create --topic $T-out --partitions 1 \
         --replication-factor 1",
    ),
    (
        Run::Wanted,
        &[3, 75],
        "$K/kafka-topics.sh --bootstrap-server $B --describe --topic $T",
    ),
    (
        Run::Always,
        &[0, 22, 10],
        "seq 1 30 | $K/kafka-console-producer.sh --bootstrap-server $B --topic $T",
    ),
    (
        Run::Always,
        &[1, 2, 8, 9, 10, 11, 12, 13, 14],
        "$K/kafka-console-consumer.sh --bootstrap-server $B --topic $T --group $G \
         --from-beginning --max-messages 30 --timeout-ms 20000 \
         --consumer-property heartbeat.interval.ms=200 --consumer-property auto.commit.interval.ms=200",
    ),
    (
        Run::Wanted,
        &[23],
        "seq 31 40 | $K/kafka-console-producer.sh --bootstrap-server $B --topic $T \
         && $K/kafka-console-consumer.sh --bootstrap-server $B --topic $T --group $G \
         --max-messages 1 --timeout-ms 10000",
    ),
    (
        Run::Wanted,
        &[12],
        "$K/kafka-console-consumer.sh --bootstrap-server $B --topic $T --group $G-beat \
         --from-beginning --timeout-ms 3000 --consumer-property heartbeat.interval.ms=100 \
         || true",
    ),
    (
        Run::Wanted,
        &[16],
        "$K/kafka-consumer-groups.sh --bootstrap-server $B --list",
    ),
    (
        Run::Wanted,
        &[15, 9, 2],
        "$K/kafka-consumer-groups.sh --bootstrap-server $B --describe --group $G",
    ),
    (
        Run::Wanted,
        &[8],
        "$K/kafka-consumer-groups.sh --bootstrap-server $B --reset-offsets --group $G \
         --topic $T --to-earliest --execute",
    ),
    (
        Run::Wanted,
        &[68, 1, 8, 9],
        "$K/kafka-console-consumer.sh --bootstrap-server $B --topic $T --group $G-next \
         --from-beginning --max-messages 30 --timeout-ms 20000 \
         --consumer-property group.protocol=consumer",
    ),
    (
        Run::Wanted,
        &[69],
        "$K/kafka-consumer-groups.sh --bootstrap-server $B --describe --group $G-next",
    ),
    (
        Run::Wanted,
        &[42],
        "$K/kafka-consumer-groups.sh --bootstrap-server $B --delete --group $G",
    ),
    (
        Run::Wanted,
        &[32],
        "$K/kafka-configs.sh --bootstrap-server $B --describe --entity-type topics --entity-name $T",
    ),
    (
        Run::Wanted,
        &[44],
        "$K/kafka-configs.sh --bootstrap-server $B --alter --entity-type topics \
         --entity-name $T --add-config retention.ms=3600000",
    ),
    (
        Run::Wanted,
        &[49],
        "$K/kafka-configs.sh --bootstrap-server $B --alter --entity-type clients \
         --entity-name $G --add-config producer_byte_rate=1048576",
    ),
    (
        Run::Wanted,
        &[48],
        "$K/kafka-configs.sh --bootstrap-server $B --describe --entity-type clients --entity-name $G",
    ),
    (
        Run::Wanted,
        &[51],
        "$K/kafka-configs.sh --bootstrap-server $B --alter --entity-type users --entity-name $G \
         --add-config 'SCRAM-SHA-256=[iterations=4096,password=capture]'",
    ),
    (
        Run::Wanted,
        &[50],
        "$K/kafka-configs.sh --bootstrap-server $B --describe --entity-type users --entity-name $G",
    ),
    (
        Run::Wanted,
        &[30],
        "$K/kafka-acls.sh --bootstrap-server $B --add --allow-principal User:$G \
         --operation Read --topic $T",
    ),
    (
        Run::Wanted,
        &[29],
        "$K/kafka-acls.sh --bootstrap-server $B --list --topic $T",
    ),
    (
        Run::Wanted,
        &[31],
        "$K/kafka-acls.sh --bootstrap-server $B --remove --allow-principal User:$G \
         --operation Read --topic $T --force",
    ),
    (
        Run::Wanted,
        &[21],
        "printf '{\"version\":1,\"partitions\":[{\"topic\":\"%s\",\"partition\":0,\"offset\":1}]}' $T \
         > /tmp/delete.json && $K/kafka-delete-records.sh --bootstrap-server $B \
         --offset-json-file /tmp/delete.json",
    ),
    (
        Run::Wanted,
        &[46],
        "$K/kafka-reassign-partitions.sh --bootstrap-server $B --list",
    ),
    (
        Run::Wanted,
        &[60],
        "$K/kafka-cluster.sh cluster-id --bootstrap-server $B",
    ),
    (
        Run::Wanted,
        &[2],
        "$K/kafka-get-offsets.sh --bootstrap-server $B --topic $T --time -1",
    ),
    (
        Run::Wanted,
        &[22, 24, 26, 10, 0],
        "$K/kafka-producer-perf-test.sh --topic $T --num-records 30 --record-size 16 \
         --throughput -1 --transactional-id $G-perf --transaction-duration-ms 100 \
         --producer-props bootstrap.servers=$B",
    ),
    (
        Run::Wanted,
        &[25, 28, 24, 26],
        "$K/kafka-run-class.sh org.apache.kafka.tools.TransactionalMessageCopier \
         --broker-list $B --transactional-id $G-copier --input-topic $T --input-partition 0 \
         --output-topic $T-out --consumer-group $G-copier --max-messages 5 \
         --transaction-size 5 --transaction-timeout 10000",
    ),
    (
        Run::Wanted,
        &[66],
        "$K/kafka-transactions.sh --bootstrap-server $B list",
    ),
    (
        Run::Wanted,
        &[17, 36],
        "$K/kafka-topics.sh --bootstrap-server $S --command-config /tmp/sasl.properties --list",
    ),
    (
        Run::Wanted,
        &[20],
        "$K/kafka-topics.sh --bootstrap-server $B --delete --topic $T-out",
    ),
];

/// Runs every script that can still reach an uncaptured version at `level`,
/// with the APIs it is for capped there.
fn run_level(recorder: &Recorder, level: i16) -> Outcome<()> {
    let topic = format!("T=capture-{level}");
    let group = format!("G=capture-{level}");
    let plain = format!("B=host.docker.internal:{}", PLAIN.0);
    let sasl = format!("S=host.docker.internal:{}", SASL.0);
    for &(run, keys, script) in SCRIPTS {
        let mut ours = keys.iter().filter(|key| recorder.keys.contains(key));
        let wanted = ours.any(|key| {
            recorder
                .capped(*key, level)
                .is_none_or(|version| !recorder.has((*key, version)))
        });
        if run == Run::Wanted && !wanted {
            continue;
        }
        let mut args = vec!["exec", "--env", "K=/opt/kafka/bin"];
        args.extend(["--env", &topic, "--env", &group]);
        args.extend(["--env", &plain, "--env", &sasl]);
        args.extend([CONTAINER, "timeout", "60", "sh", "-c", script]);
        *lock(&recorder.cap) = Some((level, keys));
        let mut succeeded = run_script(&args, level, script)?;
        if run == Run::Always && !succeeded {
            *lock(&recorder.cap) = None;
            succeeded = run_script(&args, level, script)?;
            if !succeeded {
                return Err(format!("setup failed uncapped: {script}").into());
            }
        }
    }
    *lock(&recorder.cap) = None;
    Ok(())
}

fn run_script(args: &[&str], level: i16, script: &str) -> Outcome<bool> {
    let started = Instant::now();
    let ran = Command::new("docker").args(args).output()?;
    let elapsed = started.elapsed().as_millis();
    let verdict = if ran.status.success() { "ok  " } else { "FAIL" };
    eprintln!("level {level:>5} {elapsed:>5}ms {verdict} {script:.70}");
    if !ran.status.success() {
        let output = [ran.stdout, ran.stderr].concat();
        let output = String::from_utf8_lossy(&output);
        let cause = output.lines().rfind(|line| line.contains("Exception"));
        eprintln!("    {}", cause.unwrap_or_default());
    }
    Ok(ran.status.success())
}

/// Sends `frames` on one fresh connection and returns the response to the last.
fn exchange(port: u16, frames: &[Vec<u8>]) -> std::io::Result<Vec<u8>> {
    let mut stream = TcpStream::connect(("127.0.0.1", port))?;
    stream.set_read_timeout(Some(Duration::from_secs(15)))?;
    let mut last = Err(std::io::Error::from(ErrorKind::UnexpectedEof));
    for frame in frames {
        stream.write_all(frame)?;
        last = read_frame(&mut stream);
    }
    last
}

/// `source` re-encoded at `version`.
fn reencode(source: &[u8], version: i16) -> Outcome<Vec<u8>> {
    let Frame { header, body, .. } = Frame::request_from_bytes(source)?;
    let Header::Request {
        api_key,
        correlation_id,
        client_id,
        ..
    } = header
    else {
        return Err("not a request".into());
    };
    let header = Header::Request {
        api_key,
        api_version: version,
        correlation_id,
        client_id,
    };
    Ok(Frame::request(header, fill(body, version)?)?.to_vec())
}

/// Gives `body` the fields `version` requires and the version it was decoded
/// at does not carry, from the fields it does.
fn fill(body: Body, version: i16) -> Outcome<Body> {
    Ok(match body {
        Body::MetadataRequest(metadata) if version == 0 => {
            let topics = metadata.topics.clone().or_else(|| Some(vec![]));
            metadata.topics(topics).into()
        }
        Body::ListOffsetsRequest(mut offsets) if version == 0 => {
            let partitions = offsets.topics.iter_mut().flatten();
            for partition in partitions.flat_map(|topic| topic.partitions.iter_mut().flatten()) {
                partition.max_num_offsets = Some(1);
            }
            offsets.into()
        }
        Body::AddPartitionsToTxnRequest(add) if version >= 4 => {
            let transaction = AddPartitionsToTxnTransaction::default()
                .transactional_id(
                    add.v_3_and_below_transactional_id
                        .clone()
                        .unwrap_or_default(),
                )
                .producer_id(add.v_3_and_below_producer_id.unwrap_or_default())
                .producer_epoch(add.v_3_and_below_producer_epoch.unwrap_or_default())
                .verify_only(true)
                .topics(add.v_3_and_below_topics.clone());
            AddPartitionsToTxnRequest::default()
                .transactions(Some(vec![transaction]))
                .into()
        }
        body => body,
    })
}

/// Fills each version of the recorder's keys the scripts did not reach from
/// the nearest captured request of the same API.
fn synthesize(recorder: &Recorder) -> Vec<String> {
    let mut missing = vec![];
    let advertised = lock(&recorder.advertised).clone();
    for &key in &recorder.keys {
        let Some(&(low, high)) = advertised.get(&key) else {
            let image = &recorder.image;
            missing.push(format!("API key {key}: no ApiVersions answer from {image} listed it, so only what its clients sent"));
            continue;
        };
        let Some((valid, name)) = RootMessageMeta::messages()
            .requests()
            .get(&key)
            .map(|meta| (meta.version.valid, meta.name))
        else {
            continue;
        };
        let low = floored(&[RECORD_FORMAT], key, valid.start.max(low));
        for version in low..=valid.end {
            if recorder.has((key, version)) {
                continue;
            }
            if version > high {
                missing.push(format!(
                    "{name} v{version}: {} serves up to v{high}",
                    recorder.image
                ));
                continue;
            }
            match synthesize_one(recorder, key, version) {
                Ok(exchange) => recorder.offer((key, version), exchange),
                Err(error) => missing.push(format!("{name} v{version}: {error}")),
            }
        }
    }
    missing
}

fn synthesize_one(recorder: &Recorder, key: i16, version: i16) -> Outcome<Exchange> {
    let (request, client) = {
        let exchanges = lock(&recorder.exchanges);
        let nearest = exchanges
            .iter()
            .filter(|((k, _), e)| *k == key && !e.synthesized)
            .min_by_key(|((_, v), _)| ((v - version).abs(), -v))
            .ok_or("no client sent this API at any version")?;
        (nearest.1.request.clone(), nearest.1.client.clone())
    };
    let request = reencode(&request, version)?;
    let (port, mut frames) = match key {
        17 => (SASL.1, vec![]),
        36 => {
            let exchanges = lock(&recorder.exchanges);
            let handshake = exchanges.get(&(17, 1)).ok_or("no SaslHandshake v1")?;
            (SASL.1, vec![handshake.request.clone()])
        }
        _ => (PLAIN.1, vec![]),
    };
    frames.push(request.clone());
    let response = exchange(port, &frames)?;
    Ok(Exchange {
        request,
        response,
        client,
        synthesized: true,
    })
}

fn hex(out: &mut String, bytes: &[u8]) {
    for line in bytes.chunks(44) {
        for byte in line {
            _ = write!(out, "{byte:02x}");
        }
        out.push('\n');
    }
}

/// `ProduceRequest` as `produce`, `DescribeTopicPartitionsRequest` as
/// `describe_topic_partitions`.
fn file_stem(name: &str) -> String {
    let mut stem = String::new();
    for (i, c) in name.trim_end_matches("Request").char_indices() {
        if c.is_ascii_uppercase() && i > 0 {
            stem.push('_');
        }
        stem.push(c.to_ascii_lowercase());
    }
    stem
}

fn write_fixtures(recorder: &Recorder, out: &Path) -> Outcome<()> {
    std::fs::create_dir_all(out)?;
    let exchanges = lock(&recorder.exchanges);
    for &key in &recorder.keys {
        let Some(meta) = RootMessageMeta::messages().requests().get(&key) else {
            continue;
        };
        let path = out.join(format!("{}.txt", file_stem(meta.name)));
        let mut entries = if recorder.merge {
            existing(&path)?
        } else {
            BTreeMap::new()
        };
        for ((_, version), exchange) in exchanges.range((key, i16::MIN)..=(key, i16::MAX)) {
            let source = if exchange.synthesized {
                "synthesized"
            } else {
                "client"
            };
            let (image, client) = (&recorder.image, &exchange.client);
            let mut entry = format!("request {version} {image} {source} {client}\n");
            hex(&mut entry, &exchange.request);
            _ = writeln!(entry, "response {version}");
            hex(&mut entry, &exchange.response);
            _ = entries.insert(*version, entry);
        }
        let name = meta.name.trim_end_matches("Request");
        let mut text = format!(
            "# {name} (API key {key}), captured off Apache Kafka by `just capture-wire`.\n\
             # Each entry is a request and the broker's response to it, as hex, and\n\
             # names the image it came off. `client` is the client id a Kafka client\n\
             # sent; `synthesized` is a request this crate re-encoded from a\n\
             # neighbouring capture.\n"
        );
        for entry in entries.values() {
            text.push('\n');
            text.push_str(entry);
        }
        std::fs::write(path, text)?;
    }
    Ok(())
}

/// The entries of a capture file already at `path`, by version.
fn existing(path: &Path) -> Outcome<BTreeMap<i16, String>> {
    let mut entries = BTreeMap::new();
    let Ok(text) = std::fs::read_to_string(path) else {
        return Ok(entries);
    };
    let mut current: Option<(i16, String)> = None;
    for line in text.lines() {
        if let Some(rest) = line.strip_prefix("request ") {
            entries.extend(current.take());
            let version = rest.split_whitespace().next().unwrap_or_default();
            current = Some((version.parse()?, String::new()));
        }
        if let Some((_, entry)) = current.as_mut().filter(|_| !line.is_empty()) {
            entry.push_str(line);
            entry.push('\n');
        }
    }
    entries.extend(current);
    Ok(entries)
}

/// `--keys 0,1,…` (required), `--out <dir>`, `--image <image>`, and `--merge`,
/// which keeps the entries of an existing file for every version this run did
/// not capture.
fn arguments() -> Outcome<(Recorder, PathBuf)> {
    let mut recorder = Recorder {
        image: String::from(IMAGE),
        ..Recorder::default()
    };
    let mut out = PathBuf::from("kodansu-sans-io/tests/wire");
    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        let mut value = || args.next().ok_or(format!("{arg} needs a value"));
        match arg.as_str() {
            "--keys" => {
                for key in value()?.split(',') {
                    _ = recorder.keys.insert(key.trim().parse()?);
                }
            }
            "--out" => out = value()?.into(),
            "--image" => recorder.image = value()?,
            "--merge" => recorder.merge = true,
            other => return Err(format!("unknown argument {other}").into()),
        }
    }
    if recorder.keys.is_empty() {
        return Err("--keys is required: the API keys to write fixtures for".into());
    }
    Ok((recorder, out))
}

fn main() -> Outcome<()> {
    let (recorder, out) = arguments()?;
    let recorder = Arc::new(recorder);
    proxy(PLAIN.0, PLAIN.1, Arc::clone(&recorder))?;
    proxy(SASL.0, SASL.1, Arc::clone(&recorder))?;
    let _broker = start_broker(&recorder.image)?;

    run_level(&recorder, i16::MAX)?;
    let top = lock(&recorder.advertised)
        .iter()
        .filter(|(key, _)| recorder.keys.contains(key))
        .map(|(_, (_, high))| *high)
        .max()
        .unwrap_or_default();
    for level in 0..top {
        run_level(&recorder, level)?;
    }

    let missing = synthesize(&recorder);
    write_fixtures(&recorder, &out)?;
    for line in &missing {
        eprintln!("not captured: {line}");
    }
    eprintln!("{} exchanges", lock(&recorder.exchanges).len());
    Ok(())
}
