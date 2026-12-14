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

//! Golden wire fixtures: frames captured off a real Apache Kafka broker, each
//! decoded and encoded back to the same bytes.
//!
//! `tests/wire/` holds one file per API, written by
//! `kodansu-sans-io/examples/wire_capture.rs` (`just capture-wire`, see
//! `docs/testing.md`): a request and the broker's response to it for every
//! version the broker advertises, as hex. [`captured`] runs one test per file.
//! A frame that does not survive the decode and the encode byte for byte fails
//! it, unless [`EXCEPTIONS`] names that frame and says why; and an exception
//! whose frame does round trip fails it too, so the list only shrinks.
//!
//! Below the captures are the fixtures a capture cannot stand in for: a value
//! carrying a field its version does not have, which a broker never sends, and
//! the regressions written against a particular body.

use std::fmt::Write as _;

use crate::common::init_tracing;
use kodansu_sans_io::describe_configs_response::DescribeConfigsResourceResult;
use kodansu_sans_io::describe_configs_response::DescribeConfigsResult;
use kodansu_sans_io::{ApiKey, Body, DescribeConfigsResponse, FetchResponse};
use kodansu_sans_io::{FindCoordinatorResponse, Frame, Header, ListGroupsRequest};
use kodansu_sans_io::{MetadataRequest, MetadataResponse, Result};
use pretty_assertions::assert_eq;

pub mod common;

/// Which half of an exchange a captured frame is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Side {
    Request,
    Response,
}

/// One frame of a capture file, and the line its header is on.
struct Captured {
    line: usize,
    side: Side,
    version: i16,
    bytes: Vec<u8>,
}

/// Captured frames that do not round trip, and why each is allowed not to.
const EXCEPTIONS: &[(i16, i16, Side, &str)] = &[];

/// The frames of a capture file: a `request <version> …` or
/// `response <version>` line, then the frame as hex over as many lines as it
/// takes. `#` starts a comment.
fn captures(text: &str) -> Vec<Captured> {
    let mut frames: Vec<Captured> = vec![];
    for (index, line) in text.lines().enumerate() {
        let mut words = line.split_whitespace();
        let side = match words.next() {
            None => continue,
            Some(word) if word.starts_with('#') => continue,
            Some("request") => Side::Request,
            Some("response") => Side::Response,
            Some(hex) => {
                let frame = frames.last_mut().expect("hex before any frame header");
                frame.bytes.extend(unhex(hex));
                continue;
            }
        };
        let version = words.next().and_then(|v| v.parse().ok());
        frames.push(Captured {
            line: index + 1,
            side,
            version: version.expect("a frame header names its version"),
            bytes: vec![],
        });
    }
    frames
}

fn unhex(hex: &str) -> impl Iterator<Item = u8> + '_ {
    (0..hex.len())
        .step_by(2)
        .map(|at| u8::from_str_radix(&hex[at..at + 2], 16).expect("a capture is hex"))
}

/// `captured` decoded and encoded back, as the bytes the encoder wrote.
fn reencoded(api_key: i16, captured: &Captured) -> Result<Vec<u8>> {
    let version = captured.version;
    let bytes = &captured.bytes[..];
    let encoded = match captured.side {
        Side::Request => {
            let frame = Frame::request_from_bytes(bytes)?;
            assert_eq!((api_key, version), (frame.api_key()?, frame.api_version()?));
            Frame::request(frame.header, frame.body)?
        }
        Side::Response => {
            let frame = Frame::response_from_bytes(bytes, api_key, version)?;
            Frame::response(frame.header, frame.body, api_key, version)?
        }
    };
    Ok(encoded.to_vec())
}

/// Why `captured` does not round trip, or `None` when it does.
fn mismatch(api_key: i16, captured: &Captured) -> Option<String> {
    match reencoded(api_key, captured) {
        Err(error) => Some(format!("{error:?}")),
        Ok(bytes) if bytes == captured.bytes => None,
        Ok(bytes) => {
            let pairs = bytes.iter().zip(&captured.bytes);
            let at = pairs.take_while(|(ours, theirs)| ours == theirs).count();
            let (ours, theirs) = (bytes.len(), captured.bytes.len());
            Some(format!(
                "differs at byte {at}, {ours} bytes written for {theirs}"
            ))
        }
    }
}

/// Asserts that every frame of `text`, a capture of `api_key`, round trips,
/// and that every frame [`EXCEPTIONS`] names for it still does not.
fn round_trips(api_key: i16, text: &str) {
    let heading = format!("(API key {api_key})");
    assert!(
        text.lines()
            .next()
            .is_some_and(|line| line.contains(&heading))
    );

    let mut wrong = String::new();
    let frames = captures(text);
    assert!(!frames.is_empty());
    for captured in &frames {
        let (line, side, version) = (captured.line, captured.side, captured.version);
        let excused = EXCEPTIONS
            .iter()
            .find(|(key, v, s, _)| (*key, *v, *s) == (api_key, version, side));
        match (mismatch(api_key, captured), excused) {
            (None, None) | (Some(_), Some(_)) => {}
            (None, Some((.., why))) => {
                _ = writeln!(
                    wrong,
                    "line {line}: {side:?} v{version} round trips now: {why}"
                );
            }
            (Some(why), None) => {
                _ = writeln!(wrong, "line {line}: {side:?} v{version}: {why}");
            }
        }
    }
    assert!(wrong.is_empty(), "\n{wrong}");
}

/// One test per capture file, named after it, and the list of them.
macro_rules! captured {
    ($($file:ident = $api_key:literal),+ $(,)?) => {
        /// The capture files in `tests/wire/`, each round tripped.
        mod captured {
            $(
                #[test]
                fn $file() {
                    let text = include_str!(concat!("wire/", stringify!($file), ".txt"));
                    super::round_trips($api_key, text);
                }
            )+
        }

        const CAPTURED: &[&str] = &[$(stringify!($file)),+];
    };
}

captured! {
    produce = 0,
    fetch = 1,
    list_offsets = 2,
    metadata = 3,
    offset_commit = 8,
    offset_fetch = 9,
    find_coordinator = 10,
    join_group = 11,
    heartbeat = 12,
    leave_group = 13,
    sync_group = 14,
    describe_groups = 15,
    list_groups = 16,
    sasl_handshake = 17,
    api_versions = 18,
    create_topics = 19,
    delete_topics = 20,
    delete_records = 21,
    init_producer_id = 22,
    offset_for_leader_epoch = 23,
    add_partitions_to_txn = 24,
    add_offsets_to_txn = 25,
    end_txn = 26,
    txn_offset_commit = 28,
    describe_acls = 29,
    create_acls = 30,
    delete_acls = 31,
    describe_configs = 32,
    sasl_authenticate = 36,
    delete_groups = 42,
    incremental_alter_configs = 44,
    list_partition_reassignments = 46,
    describe_client_quotas = 48,
    alter_client_quotas = 49,
    describe_user_scram_credentials = 50,
    alter_user_scram_credentials = 51,
    describe_cluster = 60,
    list_transactions = 66,
    consumer_group_heartbeat = 68,
    consumer_group_describe = 69,
    describe_topic_partitions = 75,
}

/// A capture file nothing tests would pass however wrong it was.
#[test]
fn every_capture_file_is_tested() -> Result<()> {
    let directory = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/wire");
    let mut files = vec![];
    for entry in std::fs::read_dir(directory)? {
        let name = entry?.file_name().to_string_lossy().into_owned();
        files.push(name.trim_end_matches(".txt").to_owned());
    }
    files.sort();
    let mut tested = CAPTURED.to_vec();
    tested.sort_unstable();
    assert_eq!(tested, files);
    Ok(())
}

/// The `side` frame captured at `version` in `text`.
fn capture(text: &str, side: Side, version: i16) -> Vec<u8> {
    let mut frames = captures(text).into_iter();
    let found = frames.find(|frame| (frame.side, frame.version) == (side, version));
    found.expect("a capture at that version").bytes
}

/// Asserts that the encoder drops what `set` adds to the `side` frame
/// captured at `version`: a field the version does not carry, which comes back
/// as the captured bytes.
fn drops(text: &str, side: Side, (api_key, version): (i16, i16), set: fn(&mut Body)) -> Result<()> {
    let wire = capture(text, side, version);
    let (header, mut body) = match side {
        Side::Request => Frame::request_from_bytes(&wire[..]).map(|f| (f.header, f.body))?,
        Side::Response => {
            let frame = Frame::response_from_bytes(&wire[..], api_key, version)?;
            (frame.header, frame.body)
        }
    };
    let decoded = body.clone();
    set(&mut body);
    assert_ne!(decoded, body, "the field was set");
    let encoded = match side {
        Side::Request => Frame::request(header, body)?,
        Side::Response => Frame::response(header, body, api_key, version)?,
    };
    assert_eq!(wire, &encoded[..]);
    Ok(())
}

const METADATA: &str = include_str!("wire/metadata.txt");

/// A `MetadataResponse` given topic ids, encoded at v7: `TopicId` is `10+`, so
/// the encoder drops it and writes the response the broker sent without them.
#[test]
fn metadata_response_v7_drops_topic_id() -> Result<()> {
    let _guard = init_tracing()?;
    drops(
        METADATA,
        Side::Response,
        (MetadataResponse::KEY, 7),
        |body| {
            let Body::MetadataResponse(metadata) = body else {
                unreachable!("a metadata response")
            };
            for topic in metadata.topics.iter_mut().flatten() {
                topic.topic_id = Some(*b"0123456789abcdef");
            }
        },
    )
}

/// A `MetadataResponse` given `cluster_authorized_operations`, encoded at v12.
/// The field is `8-10` — v11 deprecated it in favour of `DescribeCluster`
/// (KIP-700) — so the encoder drops it.
#[test]
fn metadata_response_v12_drops_cluster_authorized_operations() -> Result<()> {
    let _guard = init_tracing()?;
    drops(
        METADATA,
        Side::Response,
        (MetadataResponse::KEY, 12),
        |body| {
            let Body::MetadataResponse(metadata) = body else {
                unreachable!("a metadata response")
            };
            metadata.cluster_authorized_operations = Some(-1);
        },
    )
}

/// A `MetadataRequest` asking for `include_cluster_authorized_operations`,
/// encoded at v12, where the field (`8-10`) no longer is.
#[test]
fn metadata_request_v12_drops_include_cluster_authorized_operations() -> Result<()> {
    let _guard = init_tracing()?;
    drops(
        METADATA,
        Side::Request,
        (MetadataRequest::KEY, 12),
        |body| {
            let Body::MetadataRequest(metadata) = body else {
                unreachable!("a metadata request")
            };
            metadata.include_cluster_authorized_operations = Some(true);
        },
    )
}

/// A `ListGroupsRequest` filtering on group type, encoded at v4: `TypesFilter`
/// is `5+` (KIP-848), so the encoder drops it.
#[test]
fn list_groups_request_v4_drops_types_filter() -> Result<()> {
    let _guard = init_tracing()?;
    let groups = include_str!("wire/list_groups.txt");
    drops(groups, Side::Request, (ListGroupsRequest::KEY, 4), |body| {
        let Body::ListGroupsRequest(list) = body else {
            unreachable!("a list groups request")
        };
        list.types_filter = Some(vec![String::from("consumer")]);
    })
}

/// Asserts that `hex` decodes to `body` under `correlation_id`, and that `body`
/// encodes back to `hex`.
fn round_trip_response(hex: &str, correlation_id: i32, body: Body, version: i16) -> Result<()> {
    let wire: Vec<u8> = unhex(hex).collect();
    let api_key = match body {
        Body::FindCoordinatorResponse(_) => FindCoordinatorResponse::KEY,
        Body::DescribeConfigsResponse(_) => DescribeConfigsResponse::KEY,
        _ => unreachable!("a response this file states a value for"),
    };
    let header = Header::Response { correlation_id };
    let size = i32::try_from(wire.len() - 4)?;
    let expected = Frame { size, header, body };
    assert_eq!(
        expected,
        Frame::response_from_bytes(&wire[..], api_key, version)?
    );

    let Frame { header, body, .. } = expected;
    assert_eq!(wire, &Frame::response(header, body, api_key, version)?[..]);
    Ok(())
}

/// A v2 `FindCoordinator` answer naming one coordinator by the top-level
/// fields v4 replaced with a list, which is absent.
#[test]
fn find_coordinator_response_v2_000() -> Result<()> {
    let _guard = init_tracing()?;
    let mut answer = FindCoordinatorResponse::default();
    (answer.throttle_time_ms, answer.error_code) = (Some(0), Some(0));
    (answer.node_id, answer.port) = (Some(4343), Some(9092));
    answer.host = Some(String::from("127.0.0.1"));
    assert!(answer.error_message.is_none() && answer.coordinators.is_none());
    let hex = "0000001f00000003000000000000ffff000010f700093132372e302e302e3100002384";
    round_trip_response(hex, 3, answer.into(), 2)
}

/// A v4 `DescribeConfigs` answer for one topic config, whose `is_default` is
/// absent at that version and whose documentation is empty rather than null.
#[test]
fn describe_configs_response_v4_003() -> Result<()> {
    let _guard = init_tracing()?;
    let mut config = DescribeConfigsResourceResult::default();
    config.name = String::from("cleanup.policy");
    config.value = Some(String::from("compact"));
    (config.config_source, config.config_type) = (Some(5), Some(2));
    (config.synonyms, config.documentation) = (Some(vec![]), Some(String::new()));
    let (flags, unset) = ((config.read_only, config.is_sensitive), config.is_default);
    assert_eq!(((false, false), None), (flags, unset));

    let mut topic = DescribeConfigsResult::default();
    (topic.resource_type, topic.resource_name) = (2, String::from("test"));
    topic.error_message = Some(String::from("No error."));
    topic.configs = Some(vec![config]);
    assert_eq!(0, topic.error_code);

    let mut answer = DescribeConfigsResponse::default();
    answer.results = Some(vec![topic]);
    assert_eq!(0, answer.throttle_time_ms);
    let hex = concat!(
        "0000003d0000000700000000000200000a4e6f206572726f722e020574657374020f636c65616e",
        "75702e706f6c69637908636f6d70616374000500010201000000",
    );
    round_trip_response(hex, 7, answer.into(), 4)
}

/// Asserts that `encoded` survives a decode and an encode, without saying what
/// it decodes to.
///
/// What [`captured`] asserts of every capture, here for a body whose value
/// literal would be longer than the bytes: it pins that the two directions
/// agree, not that either of them is right.
fn re_encodes(encoded: &[u8], api_key: i16, api_version: i16) -> Result<()> {
    assert_eq!(
        encoded,
        &Frame::response_from_bytes(encoded, api_key, api_version)
            .and_then(|frame| Frame::response(frame.header, frame.body, api_key, api_version))?[..]
    );

    Ok(())
}

/// A `FetchResponse` whose partition holds a 1 024-byte record body.
///
/// Bytes and back with no value written down: the literal for a body that size
/// would be longer than the capture and would say nothing the capture does not.
/// This pins that the two directions agree on it, which is what the captures
/// above pin too, here on a body larger than any of them.
///
/// Decoded at v16, not the v17 in the name: that is how the capture arrived and
/// how it has always been read. `FetchResponse.json` is `validVersions 0-17`
/// and its own comment says v17 changes nothing in the response (KIP-853), so
/// the two versions decode through the same arms.
#[test]
fn fetch_response_v17_body_1024() -> Result<()> {
    let _guard = init_tracing()?;

    let v = [
        0, 0, 8, 229, 0, 0, 0, 11, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 2, 1, 157, 33, 16, 189, 7, 114,
        34, 140, 225, 73, 98, 44, 169, 175, 30, 4, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
        0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 255, 255, 255, 255, 1, 0, 0, 0, 0, 1, 0, 0, 0,
        0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 255, 255, 255, 255,
        1, 0, 0, 0, 0, 2, 0, 0, 0, 0, 0, 0, 0, 0, 0, 2, 0, 0, 0, 0, 0, 0, 0, 2, 0, 0, 0, 0, 0, 0,
        0, 0, 1, 255, 255, 255, 255, 208, 16, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 8, 67, 255, 255, 255,
        255, 2, 244, 74, 144, 98, 0, 0, 0, 0, 0, 1, 0, 0, 1, 157, 33, 16, 224, 139, 0, 0, 1, 157,
        33, 16, 224, 167, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 2, 142, 16, 0, 0, 0,
        1, 128, 16, 89, 81, 72, 72, 78, 69, 66, 83, 69, 80, 68, 78, 83, 69, 73, 70, 71, 65, 77, 83,
        85, 74, 88, 75, 79, 76, 84, 88, 83, 80, 76, 71, 72, 68, 73, 79, 89, 90, 74, 70, 78, 73, 68,
        83, 80, 87, 72, 90, 77, 75, 86, 74, 65, 88, 68, 66, 90, 70, 67, 79, 88, 89, 75, 89, 82, 74,
        79, 71, 89, 75, 68, 69, 83, 83, 74, 77, 79, 73, 73, 79, 87, 86, 75, 89, 85, 65, 86, 87, 74,
        76, 88, 83, 69, 80, 80, 70, 69, 73, 76, 86, 66, 65, 83, 72, 67, 71, 82, 72, 83, 89, 71, 73,
        70, 83, 89, 76, 86, 71, 82, 88, 67, 68, 86, 65, 66, 87, 87, 84, 82, 81, 90, 84, 77, 77, 80,
        66, 65, 88, 71, 72, 69, 80, 72, 84, 65, 83, 83, 79, 82, 89, 75, 71, 86, 80, 70, 71, 81, 89,
        74, 75, 73, 78, 83, 90, 85, 74, 76, 88, 81, 85, 85, 68, 86, 65, 76, 85, 83, 66, 70, 82, 83,
        88, 78, 81, 72, 83, 68, 70, 68, 66, 65, 75, 81, 90, 90, 78, 84, 89, 88, 70, 72, 89, 71, 68,
        80, 89, 71, 78, 82, 69, 84, 89, 65, 88, 73, 88, 88, 89, 81, 75, 77, 75, 85, 82, 68, 83, 74,
        89, 73, 90, 78, 69, 68, 65, 72, 86, 73, 86, 72, 67, 74, 65, 80, 71, 79, 66, 81, 76, 72, 85,
        90, 84, 75, 73, 87, 84, 86, 70, 69, 72, 86, 89, 80, 78, 71, 72, 73, 68, 83, 69, 82, 77, 65,
        82, 70, 88, 67, 80, 89, 70, 69, 80, 81, 77, 70, 68, 79, 84, 68, 80, 87, 78, 75, 77, 89, 82,
        77, 70, 73, 65, 66, 73, 81, 65, 87, 87, 79, 73, 70, 73, 65, 75, 78, 89, 70, 69, 80, 84, 80,
        77, 73, 88, 80, 81, 65, 88, 70, 69, 73, 75, 85, 70, 70, 88, 73, 68, 72, 73, 76, 66, 80, 67,
        66, 84, 72, 87, 68, 82, 77, 65, 76, 72, 70, 78, 68, 67, 82, 72, 65, 89, 86, 76, 76, 77, 82,
        67, 75, 74, 73, 80, 78, 80, 75, 71, 87, 67, 73, 87, 81, 67, 72, 78, 72, 83, 70, 83, 67, 84,
        89, 83, 65, 75, 83, 76, 86, 90, 67, 67, 65, 73, 69, 81, 80, 76, 74, 88, 89, 85, 79, 69, 65,
        88, 80, 82, 65, 90, 74, 84, 79, 82, 66, 77, 80, 88, 69, 72, 70, 88, 87, 87, 68, 67, 76, 89,
        75, 71, 79, 77, 83, 78, 87, 81, 82, 76, 75, 75, 83, 67, 81, 84, 71, 83, 85, 76, 76, 71, 70,
        75, 73, 77, 77, 68, 71, 85, 65, 68, 86, 88, 71, 76, 77, 88, 81, 84, 85, 83, 76, 73, 76, 89,
        74, 89, 89, 83, 72, 72, 76, 74, 90, 68, 73, 69, 83, 68, 80, 74, 88, 83, 67, 84, 65, 68, 90,
        70, 71, 73, 68, 74, 83, 68, 69, 75, 68, 79, 76, 86, 87, 73, 71, 79, 84, 68, 65, 87, 75, 87,
        79, 78, 83, 77, 89, 85, 70, 68, 84, 72, 90, 77, 78, 65, 85, 85, 89, 73, 66, 65, 71, 73, 87,
        73, 73, 84, 76, 82, 85, 83, 81, 73, 90, 90, 83, 76, 72, 83, 77, 69, 77, 75, 82, 66, 84, 84,
        77, 88, 84, 90, 72, 86, 76, 83, 68, 82, 83, 65, 81, 84, 67, 74, 88, 71, 70, 72, 69, 79, 89,
        79, 87, 89, 79, 65, 86, 67, 87, 70, 67, 73, 79, 75, 65, 68, 78, 87, 77, 88, 83, 86, 74, 68,
        81, 67, 74, 71, 68, 76, 65, 80, 90, 74, 89, 71, 69, 82, 86, 85, 83, 71, 74, 75, 74, 78, 71,
        68, 65, 78, 82, 76, 67, 85, 88, 90, 69, 88, 78, 67, 80, 79, 89, 69, 75, 83, 84, 78, 73, 76,
        89, 74, 76, 72, 77, 79, 77, 74, 77, 65, 89, 65, 74, 76, 90, 90, 87, 73, 75, 84, 90, 85, 87,
        83, 70, 76, 69, 87, 83, 76, 75, 68, 77, 75, 74, 70, 67, 75, 76, 72, 83, 78, 69, 78, 71, 74,
        84, 74, 67, 85, 74, 66, 89, 77, 65, 75, 70, 81, 76, 65, 67, 74, 70, 68, 65, 72, 81, 74, 85,
        79, 86, 73, 88, 83, 83, 83, 65, 78, 80, 84, 68, 77, 73, 78, 69, 80, 72, 70, 72, 68, 82, 79,
        89, 76, 87, 67, 84, 81, 68, 74, 85, 68, 85, 77, 75, 77, 82, 80, 75, 90, 73, 77, 90, 71, 80,
        77, 77, 90, 72, 86, 73, 69, 68, 85, 72, 85, 68, 90, 83, 85, 90, 81, 65, 69, 85, 84, 75, 74,
        72, 86, 72, 74, 85, 73, 77, 74, 86, 77, 85, 70, 82, 81, 75, 65, 86, 72, 87, 70, 85, 67, 69,
        84, 83, 80, 65, 68, 78, 86, 78, 68, 65, 71, 65, 68, 86, 68, 87, 69, 70, 69, 73, 78, 87, 88,
        78, 81, 68, 71, 83, 66, 82, 86, 70, 73, 87, 86, 70, 90, 70, 89, 85, 75, 74, 68, 75, 82, 90,
        78, 67, 77, 70, 81, 84, 86, 73, 79, 81, 69, 89, 76, 76, 90, 70, 74, 88, 90, 74, 84, 86, 79,
        87, 89, 86, 73, 73, 81, 79, 66, 88, 75, 90, 90, 82, 65, 86, 86, 70, 89, 68, 74, 83, 74, 88,
        82, 75, 66, 83, 72, 69, 88, 87, 72, 66, 88, 71, 80, 88, 67, 89, 80, 66, 81, 77, 85, 81, 80,
        67, 74, 69, 69, 82, 77, 67, 72, 86, 89, 66, 65, 68, 81, 67, 90, 85, 73, 87, 90, 65, 71, 88,
        86, 72, 87, 74, 75, 84, 70, 79, 69, 85, 67, 68, 76, 76, 77, 76, 72, 86, 84, 85, 88, 82, 82,
        67, 67, 84, 69, 79, 69, 86, 90, 82, 65, 65, 67, 83, 82, 71, 74, 77, 80, 89, 84, 81, 65, 87,
        78, 86, 80, 88, 67, 81, 79, 84, 72, 65, 68, 81, 89, 79, 72, 0, 142, 16, 0, 56, 2, 1, 128,
        16, 89, 75, 66, 81, 89, 65, 72, 86, 65, 85, 83, 79, 77, 90, 70, 82, 81, 90, 84, 84, 76, 78,
        87, 80, 90, 87, 81, 84, 80, 81, 68, 67, 77, 78, 70, 67, 87, 65, 71, 88, 89, 75, 79, 78, 72,
        88, 65, 66, 72, 66, 68, 86, 73, 81, 71, 67, 70, 68, 67, 78, 87, 83, 68, 84, 89, 73, 87, 78,
        70, 67, 71, 77, 79, 84, 74, 71, 78, 89, 70, 80, 78, 88, 76, 71, 71, 80, 86, 88, 76, 76, 72,
        72, 70, 79, 71, 73, 76, 76, 67, 84, 86, 74, 69, 80, 75, 68, 78, 69, 76, 67, 66, 89, 80, 66,
        66, 75, 89, 82, 81, 83, 90, 76, 81, 82, 66, 76, 88, 67, 76, 73, 86, 70, 66, 81, 84, 79, 68,
        65, 87, 87, 67, 88, 67, 83, 84, 87, 67, 68, 68, 65, 84, 72, 83, 77, 82, 86, 89, 77, 74, 82,
        70, 71, 66, 80, 68, 69, 69, 67, 89, 80, 78, 89, 70, 86, 90, 73, 67, 88, 71, 86, 87, 81, 73,
        68, 77, 73, 74, 79, 83, 80, 68, 81, 71, 78, 79, 72, 75, 87, 84, 86, 82, 72, 74, 71, 80, 78,
        72, 89, 82, 82, 74, 74, 73, 70, 65, 87, 86, 89, 77, 89, 70, 69, 80, 82, 88, 73, 70, 88, 82,
        74, 69, 73, 90, 74, 79, 65, 74, 86, 65, 76, 79, 70, 88, 84, 83, 73, 86, 78, 90, 86, 80, 85,
        72, 74, 70, 71, 89, 66, 65, 65, 66, 88, 88, 75, 89, 77, 89, 86, 69, 69, 75, 82, 79, 80, 79,
        81, 88, 78, 86, 84, 90, 90, 86, 72, 65, 65, 87, 82, 87, 77, 90, 89, 65, 76, 67, 87, 65, 65,
        74, 80, 81, 84, 71, 73, 73, 76, 67, 66, 89, 85, 65, 85, 81, 84, 74, 80, 84, 77, 67, 83, 71,
        75, 81, 74, 72, 74, 81, 81, 70, 65, 66, 72, 81, 80, 77, 90, 79, 81, 73, 86, 83, 74, 71, 67,
        86, 90, 77, 82, 77, 70, 73, 76, 89, 83, 67, 66, 69, 65, 76, 71, 67, 72, 81, 90, 65, 77, 80,
        77, 87, 68, 77, 65, 66, 86, 71, 71, 88, 86, 73, 76, 84, 88, 68, 79, 67, 75, 78, 88, 81, 65,
        67, 77, 76, 72, 69, 84, 88, 88, 70, 70, 65, 89, 76, 80, 68, 86, 75, 87, 86, 85, 72, 86, 90,
        81, 76, 90, 74, 85, 85, 72, 71, 90, 76, 71, 84, 74, 81, 68, 89, 77, 69, 66, 88, 87, 66, 77,
        69, 84, 81, 65, 72, 87, 86, 75, 73, 84, 78, 68, 78, 84, 74, 89, 77, 87, 90, 72, 73, 73, 76,
        80, 81, 84, 88, 90, 70, 72, 87, 79, 65, 88, 86, 73, 72, 82, 69, 86, 90, 79, 69, 88, 83, 89,
        77, 79, 85, 89, 83, 69, 78, 87, 87, 76, 66, 73, 83, 89, 65, 80, 85, 77, 68, 70, 84, 72, 71,
        81, 69, 73, 87, 67, 76, 74, 72, 90, 90, 69, 79, 89, 87, 88, 84, 85, 87, 79, 88, 69, 65, 87,
        82, 76, 73, 89, 74, 83, 71, 74, 69, 66, 85, 78, 75, 73, 67, 71, 81, 80, 90, 76, 78, 69, 87,
        66, 90, 83, 88, 68, 78, 88, 69, 82, 89, 82, 88, 65, 81, 75, 78, 66, 79, 81, 78, 75, 84, 89,
        84, 86, 86, 89, 68, 76, 69, 80, 68, 83, 76, 78, 74, 80, 76, 80, 90, 88, 74, 89, 82, 74, 72,
        69, 86, 85, 67, 74, 71, 74, 87, 88, 72, 85, 87, 89, 82, 70, 66, 81, 84, 81, 89, 90, 65, 78,
        66, 73, 72, 78, 80, 74, 67, 87, 75, 75, 87, 83, 67, 79, 79, 83, 73, 65, 78, 75, 65, 89, 84,
        72, 65, 66, 69, 84, 74, 79, 75, 84, 69, 81, 86, 81, 71, 83, 86, 76, 78, 72, 79, 85, 90, 85,
        70, 77, 71, 86, 71, 88, 82, 70, 90, 87, 82, 84, 69, 84, 87, 90, 74, 87, 72, 75, 67, 70, 84,
        66, 81, 68, 89, 79, 83, 70, 72, 76, 67, 77, 72, 87, 82, 67, 71, 69, 72, 85, 77, 81, 80, 90,
        80, 84, 86, 87, 67, 75, 73, 69, 88, 68, 71, 75, 66, 68, 86, 72, 84, 69, 86, 90, 86, 70, 83,
        77, 65, 87, 81, 76, 71, 67, 76, 74, 71, 71, 87, 68, 72, 76, 79, 71, 84, 65, 79, 90, 85, 85,
        88, 75, 65, 66, 89, 84, 87, 80, 73, 72, 69, 85, 79, 76, 66, 85, 66, 71, 73, 78, 71, 82, 86,
        89, 80, 72, 80, 77, 88, 69, 69, 78, 79, 87, 68, 72, 66, 69, 81, 84, 77, 68, 71, 84, 66, 66,
        85, 77, 71, 80, 82, 73, 75, 66, 80, 84, 66, 68, 68, 89, 77, 67, 90, 71, 83, 66, 69, 90, 84,
        79, 81, 90, 85, 74, 72, 80, 74, 78, 87, 89, 84, 90, 82, 88, 70, 82, 75, 80, 71, 80, 76, 78,
        78, 87, 79, 69, 78, 72, 67, 81, 69, 73, 76, 80, 77, 68, 89, 88, 76, 79, 78, 79, 79, 87, 76,
        69, 74, 75, 72, 65, 74, 66, 79, 82, 89, 70, 90, 80, 83, 89, 82, 89, 84, 70, 72, 88, 77, 83,
        82, 70, 88, 81, 65, 82, 76, 76, 82, 70, 84, 84, 72, 84, 89, 88, 89, 72, 81, 87, 83, 82, 65,
        73, 78, 81, 70, 83, 80, 81, 73, 83, 87, 82, 71, 73, 70, 76, 69, 82, 85, 84, 67, 88, 77, 80,
        79, 75, 76, 85, 75, 74, 66, 77, 68, 85, 86, 69, 75, 85, 69, 69, 72, 67, 80, 82, 86, 75, 84,
        71, 86, 65, 87, 70, 80, 82, 76, 81, 83, 86, 83, 78, 71, 89, 81, 75, 75, 87, 84, 80, 67, 65,
        69, 65, 77, 78, 74, 75, 72, 66, 68, 77, 85, 81, 66, 78, 77, 75, 75, 73, 76, 89, 73, 82, 79,
        66, 77, 72, 85, 86, 89, 69, 69, 87, 67, 68, 79, 71, 0, 0, 0, 1, 0, 1, 1,
    ];

    re_encodes(&v[..], FetchResponse::KEY, 16)
}
