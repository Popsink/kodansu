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

//! Every API version this broker advertises has a capture in
//! `kodansu-sans-io/tests/wire/` (DEV-812).
//!
//! `kodansu-sans-io/tests/golden.rs` round trips those captures, but it cannot
//! say whether they are the right set: what the broker advertises is decided
//! here, by its routes and the record-format floor in `kodansu-service`. A route
//! added, or a descriptor that gains a version, fails this until
//! `just capture-wire` is run again.

use std::collections::BTreeSet;
use std::net::{Ipv4Addr, SocketAddr, TcpListener as StdTcpListener};
use std::time::Duration;

use anyhow::{Result, anyhow};
use kodansu_broker::{NODE_ID, broker::Broker, coordinator::group::administrator::Controller};
use kodansu_sans_io::{ApiKey as _, ApiVersionsRequest, ApiVersionsResponse, Frame, Header};
use kodansu_storage::ArcDynStorage;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::TcpStream;
use tokio::time::{Instant, sleep};
use tokio_util::sync::CancellationToken;
use url::Url;
use uuid::Uuid;

use crate::common::init_tracing;

pub mod common;

/// Captured API versions a broker advertises that no Apache Kafka broker
/// serves together with the rest, and why each is allowed to have none.
const UNCAPTURED: &[(i16, i16, &str)] = &[];

/// The `(api key, version)` pairs `kodansu-sans-io/tests/wire/` has both a
/// request and a response for.
fn captured() -> Result<BTreeSet<(i16, i16)>> {
    let directory = concat!(env!("CARGO_MANIFEST_DIR"), "/../kodansu-sans-io/tests/wire");
    let mut pairs = BTreeSet::new();
    for entry in std::fs::read_dir(directory)? {
        let text = std::fs::read_to_string(entry?.path())?;
        let heading = text.lines().next().unwrap_or_default();
        let key = heading
            .split_once("(API key ")
            .and_then(|(_, rest)| rest.split_once(')'))
            .and_then(|(key, _)| key.parse::<i16>().ok())
            .ok_or_else(|| anyhow!("no API key in {heading:?}"))?;
        let versions = |side: &str| -> BTreeSet<i16> {
            let headers = text.lines().filter_map(|line| line.strip_prefix(side));
            let versions = headers.filter_map(|rest| rest.split_whitespace().next());
            versions
                .filter_map(|version| version.parse().ok())
                .collect()
        };
        let (requests, responses) = (versions("request "), versions("response "));
        let both = requests.intersection(&responses);
        pairs.extend(both.map(|version| (key, *version)));
    }
    Ok(pairs)
}

/// What a broker on `memory://` answers `ApiVersions` v0 with.
async fn advertised() -> Result<ApiVersionsResponse> {
    let port = StdTcpListener::bind((Ipv4Addr::LOCALHOST, 0))?
        .local_addr()?
        .port();
    let addr = SocketAddr::from((Ipv4Addr::LOCALHOST, port));
    let listener = Url::parse(&format!("tcp://{addr}"))?;
    let cancellation = CancellationToken::new();
    let mut broker = Broker::<Controller<ArcDynStorage>, ArcDynStorage>::builder()
        .node_id(NODE_ID)
        .cluster_id(Uuid::now_v7().to_string())
        .incarnation_id(Uuid::now_v7())
        .advertised_listener(listener.clone())
        .storage(Url::parse("memory://")?)
        .listener(listener)
        .cancellation(cancellation.clone())
        .silent(true)
        .build()
        .await?;
    let serving = tokio::spawn(async move { broker.serve(Instant::now()).await });

    let header = Header::Request {
        api_key: ApiVersionsRequest::KEY,
        api_version: 0,
        correlation_id: 0,
        client_id: Some("wire_fixtures".into()),
    };
    let request = Frame::request(header, ApiVersionsRequest::default().into())?;
    let deadline = Instant::now() + Duration::from_secs(10);
    let mut stream = loop {
        match TcpStream::connect(addr).await {
            Ok(stream) => break stream,
            Err(error) if Instant::now() >= deadline => return Err(error.into()),
            Err(_) => sleep(Duration::from_millis(20)).await,
        }
    };
    stream.write_all(&request).await?;
    let mut size = [0u8; 4];
    _ = stream.read_exact(&mut size).await?;
    let mut response = size.to_vec();
    response.resize(4 + usize::try_from(u32::from_be_bytes(size))?, 0);
    _ = stream.read_exact(&mut response[4..]).await?;

    cancellation.cancel();
    serving.await??;
    let frame = Frame::response_from_bytes(&response[..], ApiVersionsRequest::KEY, 0)?;
    Ok(ApiVersionsResponse::try_from(frame.body)?)
}

#[tokio::test(flavor = "multi_thread")]
async fn every_advertised_version_has_a_capture() -> Result<()> {
    let _guard = init_tracing()?;

    let captured = captured()?;
    let excused = |key, version| {
        UNCAPTURED
            .iter()
            .any(|(k, v, _)| (*k, *v) == (key, version))
    };
    let mut missing = vec![];
    for api in advertised().await?.api_keys.unwrap_or_default() {
        for version in api.min_version..=api.max_version {
            let pair = (api.api_key, version);
            if !captured.contains(&pair) && !excused(api.api_key, version) {
                missing.push(pair);
            }
        }
    }
    assert!(
        missing.is_empty(),
        "advertised, never captured: {missing:?}"
    );

    let stale = UNCAPTURED
        .iter()
        .filter(|(k, v, _)| captured.contains(&(*k, *v)));
    let stale: Vec<_> = stale.collect();
    assert!(stale.is_empty(), "captured now, still excused: {stale:?}");
    Ok(())
}
