// Copyright ⓒ 2024-2026 Peter Morgan <peter.james.morgan@gmail.com>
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
//
//! A Kafka protocol implementation that performs no I/O (it operates only on bytes)
//!
//! ## Design
//!
//! Apache Kafka defines each API message with a JSON message descriptor. Each descriptor
//! contains a list of fields together with their associated type. Each field can
//! include a range of versions for which it is valid, its encoding and whether it
//! includes tagged fields. Further background on the protocol and implementation
//! used are in the
//! [Apache Kafka protocol with serde, quote, syn and proc_macro2](https://blog.tansu.io/articles/serde-kafka-protocol)
//! article.
//!
//! Some useful starting points:
//!
//! - **Data Structures** - [`Frame`], [`Request`], [`Response`], [`Header`] and [`Body`].
//! - **Producing or fetching messages** - [`record`], [`ProduceRequest`] and [`FetchRequest`]
//!
//! ## Examples
//!
//! Encoding a [`CreateTopicsRequest`] request:
//!
//! ```
//! # use kodansu_sans_io::Error;
//! # fn main() -> Result<(), Error> {
//! use kodansu_sans_io::{
//!     ApiKey as _, CreateTopicsRequest, Frame, Header,
//!     create_topics_request::{CreatableTopic, CreatableTopicConfig},
//! };
//!
//! let header = Header::Request {
//!     api_key: CreateTopicsRequest::KEY,
//!     api_version: 7,
//!     correlation_id: 298,
//!     client_id: Some("adminclient-1".into()),
//! };
//!
//! let body = CreateTopicsRequest::default()
//!     .topics(Some(
//!         [CreatableTopic::default()
//!             .name("balances".into())
//!             .num_partitions(-1)
//!             .replication_factor(-1)
//!             .assignments(Some([].into()))
//!             .configs(Some(
//!                 [CreatableTopicConfig::default()
//!                     .name("cleanup.policy".into())
//!                     .value(Some("compact".into()))]
//!                 .into(),
//!             ))]
//!         .into(),
//!     ))
//!     .timeout_ms(30_000)
//!     .validate_only(Some(false))
//!     .into();
//!
//! let encoded = Frame::request(header, body)?;
//! # Ok(())
//! # }
//! ```
//!
//! Decoding a [`FindCoordinatorRequest`]:
//!
//! ```
//! # use kodansu_sans_io::Error;
//! # fn main() -> Result<(), Error> {
//! use kodansu_sans_io::{ApiKey as _, FindCoordinatorRequest, Frame, Header};
//!
//! let encoded = vec![
//!     0, 0, 0, 50, 0, 10, 0, 4, 0, 0, 0, 0, 0, 16, 99, 111, 110, 115, 111, 108, 101, 45, 99, 111,
//!     110, 115, 117, 109, 101, 114, 0, 0, 2, 20, 116, 101, 115, 116, 45, 99, 111, 110, 115, 117,
//!     109, 101, 114, 45, 103, 114, 111, 117, 112, 0,
//! ];
//!
//! assert_eq!(
//!     Frame {
//!         size: 50,
//!         header: Header::Request {
//!             api_key: FindCoordinatorRequest::KEY,
//!             api_version: 4,
//!             correlation_id: 0,
//!             client_id: Some("console-consumer".into())
//!         },
//!         body: FindCoordinatorRequest::default()
//!             .key(None)
//!             .key_type(Some(0))
//!             .coordinator_keys(Some(["test-consumer-group".into()].into()))
//!             .into()
//!     },
//!     Frame::request_from_bytes(&encoded[..])?
//! );
//! # Ok(())
//! # }
//! ```
//!
//! This crate includes a build time proc macro that generates simple Rust structures
//! containing all the fields present in the the Kafka message descriptor. Each generated
//! type implements [`serde::Serialize`] and [`serde::Deserialize`] traits. As part of
//! the generation phase [`MESSAGE_META`] is created, which is used by the actual message serializers.
//!
//! The Kafka protocol is implemented by [`ser::Encoder`] and [`de::Decoder`],
//! using [`MESSAGE_META`] to determine which fields are present, their serialization type
//! and whether any tagged fields can be present for a particular message version. Serializers
//! map from the [Serde Data Model](https://serde.rs/data-model.html) to the Kafka protocol or vice versa.

pub mod acl;
pub mod consumer;
pub mod de;
pub mod primitive;
pub mod record;
pub mod resource;
pub mod ser;

use bytes::{Buf, Bytes, BytesMut, TryGetError};
pub use de::Decoder;
use flate2::read::GzDecoder;
use kodansu_model::{MessageKind, MessageMeta};
use primitive::tagged::TagBuffer;
use record::deflated::Frame as RecordBatch;
pub use ser::Encoder;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use std::{
    array::TryFromSliceError,
    collections::HashMap,
    env::VarError,
    fmt::{self, Display, Formatter},
    io::{self, BufRead, Read},
    num,
    process::{ExitCode, Termination},
    str::{self, FromStr},
    string,
    sync::{Arc, OnceLock, PoisonError},
    time::{Duration, SystemTime, SystemTimeError},
};
use tracing::{debug, error, instrument, warn};
use tracing_subscriber::filter::ParseError;

/// The null topic identifier.
pub const NULL_TOPIC_ID: [u8; 16] = [0; 16];

pub trait ByteSize {
    fn size_in_bytes(&self) -> Result<usize>;
}

pub trait MaximumAllocationSize {
    fn maximum_allocation_size(&self) -> Result<usize>;
}

/// What a struct's tag buffer can cost, beyond the fields it is counted with.
///
/// In a flexible version every struct ends with a tag buffer: an
/// `UnsignedVarInt` count of the tagged fields present, then, for each one, an
/// `UnsignedVarInt` tag and an `UnsignedVarInt` length ahead of its payload.
/// None of that was counted anywhere, so `maximum_allocation_size()`
/// under-counted by a byte per struct — invisible on a small frame, where the
/// slack from counting a compact array as 4 bytes and a null field as 4 covers
/// it, and linear in the number of topic and partition structs on a large one
/// (#312).
///
/// The allowance is unconditional, because this arithmetic runs without an
/// `api_version` and cannot know whether the encoding will be flexible. That is
/// the right way round for a *maximum* allocation size: over-reserving costs a
/// few bytes per struct that are never written, and under-reserving used to cost
/// a panicked `tokio-rt-worker`.
///
/// The count varint: the number of tagged fields on a struct is known when this
/// crate is generated and is always well under 128, so one byte covers it.
pub(crate) const TAG_BUFFER_COUNT_ALLOWANCE: usize = 1;

/// What one present tagged field can cost in the tag buffer, on top of its own
/// counted size: an `UnsignedVarInt` tag — Kafka's tags are small, so one byte —
/// and an `UnsignedVarInt` length, at most five.
///
/// Charged per tagged field a struct *declares*, not per field actually present,
/// which over-reserves for the common case of a tagged field left `None`. See
/// [`TAG_BUFFER_COUNT_ALLOWANCE`] for why that direction is the safe one.
pub(crate) const TAG_FIELD_ALLOWANCE: usize = 6;

/// The tag-buffer allowance for a struct declaring `tagged_fields` tagged fields.
///
/// The generated [`MaximumAllocationSize`] impls call this rather than inlining
/// the arithmetic, which keeps it in one place and keeps the generated code free
/// of `0 *` and `1 *` — clippy's `erasing_op` and `identity_op`, both errors here
/// under `-D warnings`, and between them they cover most of the 185 message
/// types.
pub(crate) const fn tag_buffer_allowance(tagged_fields: usize) -> usize {
    TAG_BUFFER_COUNT_ALLOWANCE + (tagged_fields * TAG_FIELD_ALLOWANCE)
}

impl<T> MaximumAllocationSize for T
where
    T: ByteSize,
{
    fn maximum_allocation_size(&self) -> Result<usize> {
        self.size_in_bytes()
    }
}

impl MaximumAllocationSize for Bytes {
    fn maximum_allocation_size(&self) -> Result<usize> {
        Ok(self.len() + size_of::<i32>())
    }
}

impl MaximumAllocationSize for f64 {
    fn maximum_allocation_size(&self) -> Result<usize> {
        Ok(size_of_val(self))
    }
}

impl MaximumAllocationSize for i16 {
    fn maximum_allocation_size(&self) -> Result<usize> {
        Ok(size_of_val(self))
    }
}

impl MaximumAllocationSize for i32 {
    fn maximum_allocation_size(&self) -> Result<usize> {
        Ok(size_of_val(self))
    }
}

impl MaximumAllocationSize for i64 {
    fn maximum_allocation_size(&self) -> Result<usize> {
        Ok(size_of_val(self))
    }
}

impl MaximumAllocationSize for bool {
    fn maximum_allocation_size(&self) -> Result<usize> {
        Ok(size_of_val(self))
    }
}

impl MaximumAllocationSize for i8 {
    fn maximum_allocation_size(&self) -> Result<usize> {
        Ok(size_of_val(self))
    }
}

impl MaximumAllocationSize for String {
    fn maximum_allocation_size(&self) -> Result<usize> {
        Ok(self.len() + size_of::<i16>())
    }
}

impl MaximumAllocationSize for u16 {
    fn maximum_allocation_size(&self) -> Result<usize> {
        Ok(size_of_val(self))
    }
}

impl MaximumAllocationSize for [u8; 16] {
    fn maximum_allocation_size(&self) -> Result<usize> {
        Ok(size_of_val(self))
    }
}

impl<T> MaximumAllocationSize for Vec<T>
where
    T: MaximumAllocationSize,
{
    fn maximum_allocation_size(&self) -> Result<usize> {
        self.iter().try_fold(size_of::<i32>(), |total, element| {
            element.maximum_allocation_size().map(|size| total + size)
        })
    }
}

impl<T> MaximumAllocationSize for Option<T>
where
    T: MaximumAllocationSize,
{
    fn maximum_allocation_size(&self) -> Result<usize> {
        match self {
            Some(present) => present.maximum_allocation_size(),
            None => Ok(size_of::<i32>()),
        }
    }
}

#[derive(Debug)]
pub struct RootMessageMeta {
    pub(crate) requests: HashMap<i16, &'static MessageMeta>,
    pub(crate) responses: HashMap<i16, &'static MessageMeta>,
}

impl RootMessageMeta {
    fn new() -> Self {
        let mut root = Self {
            requests: HashMap::new(),
            responses: HashMap::new(),
        };

        for &(_, message) in &MESSAGE_META {
            let by_api_key = match message.message_kind {
                MessageKind::Request => &mut root.requests,
                MessageKind::Response => &mut root.responses,
            };
            _ = by_api_key.insert(message.api_key, message);
        }

        root
    }

    pub fn messages() -> &'static RootMessageMeta {
        static ROOT: OnceLock<RootMessageMeta> = OnceLock::new();
        ROOT.get_or_init(Self::new)
    }

    #[must_use]
    pub const fn requests(&self) -> &HashMap<i16, &'static MessageMeta> {
        &self.requests
    }

    #[must_use]
    pub const fn responses(&self) -> &HashMap<i16, &'static MessageMeta> {
        &self.responses
    }
}

pub trait ApiKey {
    const KEY: i16;
}

pub trait ApiName {
    const NAME: &'static str;
}

/// All Kafka API requests implement this trait
pub trait Request:
    ApiKey + ApiName + fmt::Debug + Default + Into<Body> + Send + Sync + TryFrom<Body> + 'static
{
    type Response: Response;
}

/// All Kafka API responses implement this trait
pub trait Response:
    ApiKey + ApiName + fmt::Debug + Default + Into<Body> + Send + Sync + TryFrom<Body> + 'static
{
    type Request: Request;
}

#[derive(Clone, Debug, thiserror::Error)]
pub enum Error {
    ApiError(ErrorCode),
    EnvVar(VarError),
    FromUtf8(string::FromUtf8Error),
    InvalidAckValue(i16),
    InvalidConsumerProtocolSubscriptionVersion(i16),
    InvalidCoordinatorType(i8),
    InvalidIsolationLevel(i8),
    InvalidOpType(i8),
    InvalidScramMechanism(i8),
    Io(Arc<io::Error>),
    Message(String),
    MessageMaxSizeExceeded(usize),
    NoSuchField(&'static str),
    NoSuchMessage(&'static str),
    NoSuchRequest(i16),
    NotAuthenticated,
    /// A field that is valid at the negotiated version, and not nullable, was
    /// left `None`.
    ///
    /// The wire format is positional: there is no encoding for "absent" here,
    /// so writing nothing does not shorten the message, it shifts everything
    /// after it. The peer reads the following bytes as this field and either
    /// fails to decode or — worse — succeeds with fabricated values (#351).
    ///
    /// Carries the dotted path to the field and the API version it was being
    /// encoded at.
    OmittedNonNullableField {
        field: String,
        api_version: Option<i16>,
    },
    Overflow,
    ParseFilter(Arc<ParseError>),
    ParseScram(String),
    Poison,
    ResponseFrame,
    Snap(#[from] snap::Error),
    StringWithoutApiVersion,
    StringWithoutLength,
    SystemTime(SystemTimeError),
    TansuModel(kodansu_model::Error),
    TryFromInt(#[from] num::TryFromIntError),
    TryFromSlice(#[from] TryFromSliceError),
    TryGet(Arc<TryGetError>),
    UnexpectedType(String),
    UnknownApiErrorCode(i16),
    UnknownAssignor(String),
    UnknownCompressionType(i16),
    UnknownScramMechanism(i8),
    UnknownContainer,
    Utf8(str::Utf8Error),
}

pub type Result<T, E = Error> = std::result::Result<T, E>;

impl Display for Error {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        if let Self::Message(message) = self {
            return f.write_str(message);
        }
        write!(f, "{self:?}")
    }
}

impl<T> From<PoisonError<T>> for Error {
    fn from(_value: PoisonError<T>) -> Self {
        Error::Poison
    }
}

impl serde::ser::Error for Error {
    fn custom<T: Display>(msg: T) -> Self {
        Self::Message(format!("{msg}"))
    }
}

impl serde::de::Error for Error {
    fn custom<T: Display>(msg: T) -> Self {
        Self::Message(format!("{msg}"))
    }
}

impl From<io::Error> for Error {
    fn from(value: io::Error) -> Self {
        Error::Io(value.into())
    }
}

impl From<TryGetError> for Error {
    fn from(value: TryGetError) -> Self {
        Error::TryGet(value.into())
    }
}

impl From<ParseError> for Error {
    fn from(value: ParseError) -> Self {
        Error::ParseFilter(value.into())
    }
}

impl From<str::Utf8Error> for Error {
    fn from(value: str::Utf8Error) -> Self {
        Error::Utf8(value)
    }
}

impl From<string::FromUtf8Error> for Error {
    fn from(value: string::FromUtf8Error) -> Self {
        Error::FromUtf8(value)
    }
}

impl From<kodansu_model::Error> for Error {
    fn from(value: kodansu_model::Error) -> Self {
        Error::TansuModel(value)
    }
}

impl From<VarError> for Error {
    fn from(value: VarError) -> Self {
        Error::EnvVar(value)
    }
}

impl From<SystemTimeError> for Error {
    fn from(value: SystemTimeError) -> Self {
        Error::SystemTime(value)
    }
}

/// A Kafka API frame prefixed with its length, followed by a header and the message body.
///
/// # Examples
///
/// ## Encoding
///
/// Encoding a [`CreateTopicsRequest`] request:
///
/// ```
/// use kodansu_sans_io::{
///     ApiKey as _, CreateTopicsRequest, Frame, Header,
///     create_topics_request::{CreatableTopic, CreatableTopicConfig},
/// };
///
/// let header = Header::Request {
///     api_key: CreateTopicsRequest::KEY,
///     api_version: 7,
///     correlation_id: 298,
///     client_id: Some("adminclient-1".into()),
/// };
///
/// let body = CreateTopicsRequest::default()
///     .topics(Some(
///         [CreatableTopic::default()
///             .name("balances".into())
///             .num_partitions(-1)
///             .replication_factor(-1)
///             .assignments(Some([].into()))
///             .configs(Some(
///                 [CreatableTopicConfig::default()
///                     .name("cleanup.policy".into())
///                     .value(Some("compact".into()))]
///                 .into(),
///             ))]
///         .into(),
///     ))
///     .timeout_ms(30_000)
///     .validate_only(Some(false))
///     .into();
///
/// let encoded = Frame::request(header, body).unwrap();
/// ```
///
/// ## Decoding
///
/// Decoding a [`FindCoordinatorRequest`]:
///
/// ```
/// use kodansu_sans_io::{ApiKey as _, FindCoordinatorRequest, Frame, Header};
///
/// let encoded = vec![
///     0, 0, 0, 50, 0, 10, 0, 4, 0, 0, 0, 0, 0, 16, 99, 111, 110, 115, 111, 108, 101, 45, 99, 111,
///     110, 115, 117, 109, 101, 114, 0, 0, 2, 20, 116, 101, 115, 116, 45, 99, 111, 110, 115, 117,
///     109, 101, 114, 45, 103, 114, 111, 117, 112, 0,
/// ];
///
/// assert_eq!(
///     Frame {
///         size: 50,
///         header: Header::Request {
///             api_key: FindCoordinatorRequest::KEY,
///             api_version: 4,
///             correlation_id: 0,
///             client_id: Some("console-consumer".into())
///         },
///         body: FindCoordinatorRequest::default()
///             .key(None)
///             .key_type(Some(0))
///             .coordinator_keys(Some(["test-consumer-group".into()].into()))
///             .into()
///     },
///     Frame::request_from_bytes(&encoded[..]).unwrap()
/// );
/// ```
#[derive(Clone, Debug, Deserialize, PartialEq, PartialOrd, Serialize)]
pub struct Frame {
    /// The size of this frame.
    pub size: i32,

    /// The frame header.
    pub header: Header,

    /// The frame body.
    pub body: Body,
}

impl MaximumAllocationSize for Frame {
    fn maximum_allocation_size(&self) -> Result<usize> {
        let parts = [
            self.size.maximum_allocation_size()?,
            self.header.maximum_allocation_size()?,
            self.body.maximum_allocation_size()?,
        ];
        Ok(parts.iter().sum())
    }
}

/// Overwrites the placeholder `size` an encoded frame starts with by the
/// length of everything after it.
fn fix_length(mut encoded: BytesMut) -> Result<Bytes> {
    let (size, rest) = encoded
        .split_first_chunk_mut::<{ size_of::<i32>() }>()
        .ok_or(Error::Overflow)?;
    *size = i32::try_from(rest.len())?.to_be_bytes();
    Ok(encoded.freeze())
}

impl Frame {
    fn elapsed_millis(start: SystemTime) -> u64 {
        let Ok(elapsed) = start.elapsed() else {
            return 0;
        };
        u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX)
    }

    /// A frame of `header` and `body` whose `size` [`fix_length`] fills in
    /// once the rest is encoded.
    fn sizeless(header: Header, body: Body) -> Self {
        Self {
            size: 0,
            header,
            body,
        }
    }

    /// Encodes this frame with the encoder `with` builds over a buffer sized
    /// for it.
    fn encode(&self, with: impl FnOnce(BytesMut) -> Encoder) -> Result<Bytes> {
        let mut encoder = with(BytesMut::with_capacity(self.maximum_allocation_size()?));
        self.serialize(&mut encoder)?;
        fix_length(encoder.into())
    }

    /// serialize an API request into a frame of bytes
    #[instrument(skip_all)]
    pub fn request(header: Header, body: Body) -> Result<Bytes> {
        Self::sizeless(header, body).encode(Encoder::request)
    }

    /// deserialize bytes into an API request frame
    #[instrument(skip_all)]
    pub fn request_from_bytes(encoded: impl Buf) -> Result<Frame> {
        let start = SystemTime::now();
        let mut reader = encoded.reader();
        let frame = Self::deserialize(&mut Decoder::request(&mut reader))?;
        debug!(?frame, elapsed_millis = Self::elapsed_millis(start));
        Ok(frame)
    }

    /// serialize an API response into a frame of bytes
    #[instrument(skip(header, body))]
    pub fn response(header: Header, body: Body, api_key: i16, api_version: i16) -> Result<Bytes> {
        Self::sizeless(header, body)
            .encode(|buffer| Encoder::response(buffer, api_key, api_version))
    }

    /// deserialize bytes into an API response frame
    #[instrument(skip_all)]
    pub fn response_from_bytes(bytes: impl Buf, api_key: i16, api_version: i16) -> Result<Frame> {
        let start = SystemTime::now();
        let mut reader = bytes.reader();
        let frame = Self::deserialize(&mut Decoder::response(&mut reader, api_key, api_version))?;
        debug!(elapsed_millis = Self::elapsed_millis(start));
        Ok(frame)
    }

    /// API request key
    pub fn api_key(&self) -> Result<i16> {
        match self.header {
            Header::Request { api_key, .. } => Ok(api_key),
            Header::Response { .. } => Err(Error::ResponseFrame),
        }
    }

    /// API name
    pub fn api_name(&self) -> &str {
        self.body.api_name()
    }

    /// API request version
    pub fn api_version(&self) -> Result<i16> {
        match self.header {
            Header::Request { api_version, .. } => Ok(api_version),
            Header::Response { .. } => Err(Error::ResponseFrame),
        }
    }

    /// API request/response correlation ID
    pub fn correlation_id(&self) -> Result<i32> {
        let (Header::Request { correlation_id, .. } | Header::Response { correlation_id }) =
            self.header;
        Ok(correlation_id)
    }

    /// API request client ID
    pub fn client_id(&self) -> Result<Option<&str>> {
        match &self.header {
            Header::Request { client_id, .. } => Ok(client_id.as_deref()),
            Header::Response { .. } => Err(Error::ResponseFrame),
        }
    }
}

/// A Kafka API request or response header.
#[derive(Clone, Debug, Deserialize, PartialEq, PartialOrd, Serialize)]
#[serde(try_from = "HeaderMezzanine")]
#[serde(into = "HeaderMezzanine")]
pub enum Header {
    /// An API request header.
    Request {
        /// The API key being used for this request.
        api_key: i16,

        /// The API version being used for this request.
        api_version: i16,

        /// The correlation ID that should be used by the response to this request.
        correlation_id: i32,

        /// An optional client ID.
        client_id: Option<String>,
    },

    /// An API Response header.
    Response {
        /// The correlation ID for the corresponding request.
        correlation_id: i32,
    },
}

/// The API version a request arrived at, placed in a service's context by the
/// layer that decoded its frame.
///
/// A typed request does not carry its version: the decoder spends it choosing
/// which fields to read. That is enough until a field means different things in
/// different versions with the same shape on the wire — `Metadata`'s empty
/// topic list is "every topic" at v0 and "no topics" from v1 (#593) — and then
/// the handler has to ask.
///
/// Absent when a request was built in process rather than read off a
/// connection; a handler then treats it as the latest version, which is the
/// version an in-process client encodes at.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct RequestApiVersion(pub i16);

impl MaximumAllocationSize for Header {
    fn maximum_allocation_size(&self) -> Result<usize> {
        let fields = match self {
            Self::Request {
                api_key,
                api_version,
                correlation_id,
                client_id,
            } => {
                api_key.maximum_allocation_size()?
                    + api_version.maximum_allocation_size()?
                    + correlation_id.maximum_allocation_size()?
                    + client_id.maximum_allocation_size()?
            }
            Self::Response { correlation_id } => correlation_id.maximum_allocation_size()?,
        };

        // Either header ends with a tag buffer in a flexible version (#312).
        Ok(fields + TAG_BUFFER_COUNT_ALLOWANCE)
    }
}

#[derive(Clone, Debug, Deserialize, PartialEq, PartialOrd, Serialize)]
pub(crate) enum HeaderMezzanine {
    Request {
        api_key: i16,
        api_version: i16,
        correlation_id: i32,
        client_id: Option<String>,
        tag_buffer: Option<TagBuffer>,
    },
    Response {
        correlation_id: i32,
        tag_buffer: Option<TagBuffer>,
    },
}

impl TryFrom<HeaderMezzanine> for Header {
    type Error = Error;

    fn try_from(value: HeaderMezzanine) -> Result<Self, Self::Error> {
        debug!(?value);

        let header = match value {
            HeaderMezzanine::Response {
                correlation_id,
                tag_buffer: _,
            } => Self::Response { correlation_id },
            HeaderMezzanine::Request {
                api_key,
                api_version,
                correlation_id,
                client_id,
                tag_buffer: _,
            } => Self::Request {
                api_key,
                api_version,
                correlation_id,
                client_id,
            },
        };
        Ok(header)
    }
}

impl From<Header> for HeaderMezzanine {
    fn from(value: Header) -> Self {
        debug!(?value);

        let tag_buffer = Some(TagBuffer(Vec::new()));
        match value {
            Header::Response { correlation_id } => Self::Response {
                correlation_id,
                tag_buffer,
            },
            Header::Request {
                api_key,
                api_version,
                correlation_id,
                client_id,
            } => Self::Request {
                api_key,
                api_version,
                correlation_id,
                client_id,
                tag_buffer,
            },
        }
    }
}

/// Gives [`ErrorCode`] its wire code and Kafka's message for it, from one
/// table: a code Kafka adds is one line here, not an arm in each of three
/// matches that can drift apart.
macro_rules! error_codes {
    ($($variant:ident = $code:literal => $message:literal,)+) => {
        impl ErrorCode {
            const fn from_wire(code: i16) -> Option<Self> {
                match code {
                    $($code => Some(Self::$variant),)+
                    _ => None,
                }
            }

            const fn wire_code(self) -> i16 {
                match self {
                    $(Self::$variant => $code,)+
                }
            }

            const fn message(self) -> &'static str {
                match self {
                    $(Self::$variant => $message,)+
                }
            }
        }
    };
}

error_codes! {
    UnknownServerError = -1 => "The server experienced an unexpected error when processing the \
        request.",
    None = 0 => "No error.",
    OffsetOutOfRange = 1 => "The requested offset is not within the range of offsets maintained \
        by the server.",
    CorruptMessage = 2 => "This message has failed its CRC checksum, exceeds the valid size, has \
        a null key for a compacted topic, or is otherwise corrupt.",
    UnknownTopicOrPartition = 3 => "This server does not host this topic-partition.",
    InvalidFetchSize = 4 => "The requested fetch size is invalid.",
    LeaderNotAvailable = 5 => "There is no leader for this topic-partition as we are in the \
        middle of a leadership election.",
    NotLeaderOrFollower = 6 => "For requests intended only for the leader, this error indicates \
        that the broker is not the current leader. For requests intended for any replica, this \
        error indicates that the broker is not a replica of the topic partition.",
    RequestTimedOut = 7 => "The request timed out.",
    BrokerNotAvailable = 8 => "The broker is not available.",
    ReplicaNotAvailable = 9 => "The replica is not available for the requested topic-partition. \
        Produce/Fetch requests and other requests intended only for the leader or follower return \
        NOT_LEADER_OR_FOLLOWER if the broker is not a replica of the topic-partition.",
    MessageTooLarge = 10 => "The request included a message larger than the max message size the \
        server will accept.",
    StaleControllerEpoch = 11 => "The controller moved to another broker.",
    OffsetMetadataTooLarge = 12 => "The metadata field of the offset request was too large.",
    NetworkException = 13 => "The server disconnected before a response was received.",
    CoordinatorLoadInProgress = 14 => "The coordinator is loading and hence can't process \
        requests.",
    CoordinatorNotAvailable = 15 => "The coordinator is not available.",
    NotCoordinator = 16 => "This is not the correct coordinator.",
    InvalidTopicException = 17 => "The request attempted to perform an operation on an invalid \
        topic.",
    RecordListTooLarge = 18 => "The request included message batch larger than the configured \
        segment size on the server.",
    NotEnoughReplicas = 19 => "Messages are rejected since there are fewer in-sync replicas than \
        required.",
    NotEnoughReplicasAfterAppend = 20 => "Messages are written to the log, but to fewer in-sync \
        replicas than required.",
    InvalidRequiredAcks = 21 => "Produce request specified an invalid value for required acks.",
    IllegalGeneration = 22 => "Specified group generation id is not valid.",
    InconsistentGroupProtocol = 23 => "The group member's supported protocols are incompatible \
        with those of existing members or first group member tried to join with empty protocol \
        type or empty protocol list.",
    InvalidGroupId = 24 => "The configured groupId is invalid.",
    UnknownMemberId = 25 => "The coordinator is not aware of this member.",
    InvalidSessionTimeout = 26 => "The session timeout is not within the range allowed by the \
        broker (as configured by group.min.session.timeout.ms and group.max.session.timeout.ms).",
    RebalanceInProgress = 27 => "The group is rebalancing, so a rejoin is needed.",
    InvalidCommitOffsetSize = 28 => "The committing offset data size is not valid.",
    TopicAuthorizationFailed = 29 => "Topic authorization failed.",
    GroupAuthorizationFailed = 30 => "Group authorization failed.",
    ClusterAuthorizationFailed = 31 => "Cluster authorization failed.",
    InvalidTimestamp = 32 => "The timestamp of the message is out of acceptable range.",
    UnsupportedSaslMechanism = 33 => "The broker does not support the requested SASL mechanism.",
    IllegalSaslState = 34 => "Request is not valid given the current SASL state.",
    UnsupportedVersion = 35 => "The version of API is not supported.",
    TopicAlreadyExists = 36 => "Topic with this name already exists.",
    InvalidPartitions = 37 => "Number of partitions is below 1.",
    InvalidReplicationFactor = 38 => "Replication factor is below 1 or larger than the number of \
        available brokers.",
    InvalidReplicaAssignment = 39 => "Replica assignment is invalid.",
    InvalidConfig = 40 => "Configuration is invalid.",
    NotController = 41 => "This is not the correct controller for this cluster.",
    InvalidRequest = 42 => "This most likely occurs because of a request being malformed by the \
        client library or the message was sent to an incompatible broker. See the broker logs for \
        more details.",
    UnsupportedForMessageFormat = 43 => "The message format version on the broker does not \
        support the request.",
    PolicyViolation = 44 => "Request parameters do not satisfy the configured policy.",
    OutOfOrderSequenceNumber = 45 => "The broker received an out of order sequence number.",
    DuplicateSequenceNumber = 46 => "The broker received a duplicate sequence number.",
    InvalidProducerEpoch = 47 => "Producer attempted to produce with an old epoch.",
    InvalidTxnState = 48 => "The producer attempted a transactional operation in an invalid state.",
    InvalidProducerIdMapping = 49 => "The producer attempted to use a producer id which is not \
        currently assigned to its transactional id.",
    InvalidTransactionTimeout = 50 => "The transaction timeout is larger than the maximum value \
        allowed by the broker (as configured by transaction.max.timeout.ms).",
    ConcurrentTransactions = 51 => "The producer attempted to update a transaction while another \
        concurrent operation on the same transaction was ongoing.",
    TransactionCoordinatorFenced = 52 => "Indicates that the transaction coordinator sending a \
        WriteTxnMarker is no longer the current coordinator for a given producer.",
    TransactionalIdAuthorizationFailed = 53 => "Transactional Id authorization failed.",
    SecurityDisabled = 54 => "Security features are disabled.",
    OperationNotAttempted = 55 => "The broker did not attempt to execute this operation. This may \
        happen for batched RPCs where some operations in the batch failed, causing the broker to \
        respond without trying the rest.",
    KafkaStorageError = 56 => "Disk error when trying to access log file on the disk.",
    LogDirNotFound = 57 => "The user-specified log directory is not found in the broker config.",
    SaslAuthenticationFailed = 58 => "SASL Authentication failed.",
    UnknownProducerId = 59 => "This exception is raised by the broker if it could not locate the \
        producer metadata associated with the producerId in question. This could happen if, for \
        instance, the producer's records were deleted because their retention time had elapsed. \
        Once the last records of the producerId are removed, the producer's metadata is removed \
        from the broker, and future appends by the producer will return this exception.",
    ReassignmentInProgress = 60 => "A partition reassignment is in progress.",
    DelegationTokenAuthDisabled = 61 => "Delegation Token feature is not enabled.",
    DelegationTokenNotFound = 62 => "Delegation Token is not found on server.",
    DelegationTokenOwnerMismatch = 63 => "Specified Principal is not valid Owner/Renewer.",
    DelegationTokenRequestNotAllowed = 64 => "Delegation Token requests are not allowed on \
        PLAINTEXT/1-way SSL channels and on delegation token authenticated channels.",
    DelegationTokenAuthorizationFailed = 65 => "Delegation Token authorization failed.",
    DelegationTokenExpired = 66 => "Delegation Token is expired.",
    InvalidPrincipalType = 67 => "Supplied principalType is not supported.",
    NonEmptyGroup = 68 => "The group is not empty.",
    GroupIdNotFound = 69 => "The group id does not exist.",
    FetchSessionIdNotFound = 70 => "The fetch session ID was not found.",
    InvalidFetchSessionEpoch = 71 => "The fetch session epoch is invalid.",
    ListenerNotFound = 72 => "There is no listener on the leader broker that matches the listener \
        on which metadata request was processed.",
    TopicDeletionDisabled = 73 => "Topic deletion is disabled.",
    FencedLeaderEpoch = 74 => "The leader epoch in the request is older than the epoch on the \
        broker.",
    UnknownLeaderEpoch = 75 => "The leader epoch in the request is newer than the epoch on the \
        broker.",
    UnsupportedCompressionType = 76 => "The requesting client does not support the compression \
        type of given partition.",
    StaleBrokerEpoch = 77 => "Broker epoch has changed.",
    OffsetNotAvailable = 78 => "The leader high watermark has not caught up from a recent leader \
        election so the offsets cannot be guaranteed to be monotonically increasing.",
    MemberIdRequired = 79 => "The group member needs to have a valid member id before actually \
        entering a consumer group.",
    PreferredLeaderNotAvailable = 80 => "The preferred leader was not available.",
    GroupMaxSizeReached = 81 => "The consumer group has reached its max size.",
    FencedInstanceId = 82 => "The broker rejected this static consumer since another consumer \
        with the same group.instance.id has registered with a different member.id.",
    EligibleLeadersNotAvailable = 83 => "Eligible topic partition leaders are not available.",
    ElectionNotNeeded = 84 => "Leader election not needed for topic partition.",
    NoReassignmentInProgress = 85 => "No partition reassignment is in progress.",
    GroupSubscribedToTopic = 86 => "Deleting offsets of a topic is forbidden while the consumer \
        group is actively subscribed to it.",
    InvalidRecord = 87 => "This record has failed the validation on broker and hence will be \
        rejected.",
    UnstableOffsetCommit = 88 => "There are unstable offsets that need to be cleared.",
    ThrottlingQuotaExceeded = 89 => "The throttling quota has been exceeded.",
    ProducerFenced = 90 => "There is a newer producer with the same transactionalId which fences \
        the current one.",
    ResourceNotFound = 91 => "A request illegally referred to a resource that does not exist.",
    DuplicateResource = 92 => "A request illegally referred to the same resource twice.",
    UnacceptableCredential = 93 => "Requested credential would not meet criteria for \
        acceptability.",
    InconsistentVoterSet = 94 => "Indicates that the either the sender or recipient of a \
        voter-only request is not one of the expected voters",
    InvalidUpdateVersion = 95 => "The given update version was invalid.",
    FeatureUpdateFailed = 96 => "Unable to update finalized features due to an unexpected server \
        error.",
    PrincipalDeserializationFailure = 97 => "Request principal deserialization failed during \
        forwarding. This indicates an internal error on the broker cluster security setup.",
    SnapshotNotFound = 98 => "Requested snapshot was not found",
    PositionOutOfRange = 99 => "Requested position is not greater than or equal to zero, and less \
        than the size of the snapshot.",
    UnknownTopicId = 100 => "This server does not host this topic ID.",
    DuplicateBrokerRegistration = 101 => "This broker ID is already in use.",
    BrokerIdNotRegistered = 102 => "The given broker ID was not registered.",
    InconsistentTopicId = 103 => "The log's topic ID did not match the topic ID in the request",
    InconsistentClusterId = 104 => "The clusterId in the request does not match that found on the \
        server",
    TransactionalIdNotFound = 105 => "The transactionalId could not be found",
    FetchSessionTopicIdError = 106 => "The fetch session encountered inconsistent topic ID usage",
    IneligibleReplica = 107 => "The new ISR contains at least one ineligible replica.",
    NewLeaderElected = 108 => "The AlterPartition request successfully updated the partition \
        state but the leader has changed.",
    OffsetMovedToTieredStorage = 109 => "The requested offset is moved to tiered storage.",
    FencedMemberEpoch = 110 => "The member epoch is fenced by the group coordinator. The member \
        must abandon all its partitions and rejoin.",
    UnreleasedInstanceId = 111 => "The instance ID is still used by another member in the \
        consumer group. That member must leave first.",
    UnsupportedAssignor = 112 => "The assignor or its version range is not supported by the \
        consumer group.",
    StaleMemberEpoch = 113 => "The member epoch is stale. The member must retry after receiving \
        its updated member epoch via the ConsumerGroupHeartbeat API.",
    MismatchedEndpointType = 114 => "The request was sent to an endpoint of the wrong type.",
    UnsupportedEndpointType = 115 => "This endpoint type is not supported yet.",
    UnknownControllerId = 116 => "This controller ID is not known.",
    UnknownSubscriptionId = 117 => "Client sent a push telemetry request with an invalid or \
        outdated subscription ID.",
    TelemetryTooLarge = 118 => "Client sent a push telemetry request larger than the maximum size \
        the broker will accept.",
    InvalidRegistration = 119 => "The controller has considered the broker registration to be \
        invalid.",
    InvalidRegularExpression = 128 => "The regular expression is not valid.",
}

impl Termination for ErrorCode {
    fn report(self) -> ExitCode {
        match self {
            Self::None => ExitCode::SUCCESS,
            _ => ExitCode::FAILURE,
        }
    }
}

impl TryFrom<i16> for ErrorCode {
    type Error = Error;

    fn try_from(value: i16) -> Result<Self, Self::Error> {
        Self::from_wire(value).ok_or(Error::UnknownApiErrorCode(value))
    }
}

impl TryFrom<&i16> for ErrorCode {
    type Error = Error;

    fn try_from(value: &i16) -> Result<Self, Self::Error> {
        Self::try_from(*value)
    }
}

impl From<ErrorCode> for i16 {
    fn from(value: ErrorCode) -> Self {
        value.wire_code()
    }
}

impl From<&ErrorCode> for i16 {
    fn from(value: &ErrorCode) -> Self {
        value.wire_code()
    }
}

impl Display for ErrorCode {
    // One arm per Kafka error code, each its upstream message: it grows with
    // the protocol rather than with any logic, so it is exempt here rather
    // than by widening the threshold for every function (#625).
    #[allow(clippy::too_many_lines)]
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.write_str(self.message())
    }
}

#[non_exhaustive]
#[derive(
    Clone, Copy, Default, Deserialize, Eq, Hash, Debug, Ord, PartialEq, PartialOrd, Serialize,
)]
/// Kafka API response error codes.
pub enum ErrorCode {
    UnknownServerError,
    #[default]
    None,
    OffsetOutOfRange,
    CorruptMessage,
    UnknownTopicOrPartition,
    InvalidFetchSize,
    LeaderNotAvailable,
    NotLeaderOrFollower,
    RequestTimedOut,
    BrokerNotAvailable,
    ReplicaNotAvailable,
    MessageTooLarge,
    StaleControllerEpoch,
    OffsetMetadataTooLarge,
    NetworkException,
    CoordinatorLoadInProgress,
    CoordinatorNotAvailable,
    NotCoordinator,
    InvalidTopicException,
    RecordListTooLarge,
    NotEnoughReplicas,
    NotEnoughReplicasAfterAppend,
    InvalidRequiredAcks,
    IllegalGeneration,
    InconsistentGroupProtocol,
    InvalidGroupId,
    UnknownMemberId,
    InvalidSessionTimeout,
    RebalanceInProgress,
    InvalidCommitOffsetSize,
    TopicAuthorizationFailed,
    GroupAuthorizationFailed,
    ClusterAuthorizationFailed,
    InvalidTimestamp,
    UnsupportedSaslMechanism,
    IllegalSaslState,
    UnsupportedVersion,
    TopicAlreadyExists,
    InvalidPartitions,
    InvalidReplicationFactor,
    InvalidReplicaAssignment,
    InvalidConfig,
    NotController,
    InvalidRequest,
    UnsupportedForMessageFormat,
    PolicyViolation,
    OutOfOrderSequenceNumber,
    DuplicateSequenceNumber,
    InvalidProducerEpoch,
    InvalidTxnState,
    InvalidProducerIdMapping,
    InvalidTransactionTimeout,
    ConcurrentTransactions,
    TransactionCoordinatorFenced,
    TransactionalIdAuthorizationFailed,
    SecurityDisabled,
    OperationNotAttempted,
    KafkaStorageError,
    LogDirNotFound,
    SaslAuthenticationFailed,
    UnknownProducerId,
    ReassignmentInProgress,
    DelegationTokenAuthDisabled,
    DelegationTokenNotFound,
    DelegationTokenOwnerMismatch,
    DelegationTokenRequestNotAllowed,
    DelegationTokenAuthorizationFailed,
    DelegationTokenExpired,
    InvalidPrincipalType,
    NonEmptyGroup,
    GroupIdNotFound,
    FetchSessionIdNotFound,
    InvalidFetchSessionEpoch,
    ListenerNotFound,
    TopicDeletionDisabled,
    FencedLeaderEpoch,
    UnknownLeaderEpoch,
    UnsupportedCompressionType,
    StaleBrokerEpoch,
    OffsetNotAvailable,
    MemberIdRequired,
    PreferredLeaderNotAvailable,
    GroupMaxSizeReached,
    FencedInstanceId,
    EligibleLeadersNotAvailable,
    ElectionNotNeeded,
    NoReassignmentInProgress,
    GroupSubscribedToTopic,
    InvalidRecord,
    UnstableOffsetCommit,
    ThrottlingQuotaExceeded,
    ProducerFenced,
    ResourceNotFound,
    DuplicateResource,
    UnacceptableCredential,
    InconsistentVoterSet,
    InvalidUpdateVersion,
    FeatureUpdateFailed,
    PrincipalDeserializationFailure,
    SnapshotNotFound,
    PositionOutOfRange,
    UnknownTopicId,
    DuplicateBrokerRegistration,
    BrokerIdNotRegistered,
    InconsistentTopicId,
    InconsistentClusterId,
    TransactionalIdNotFound,
    FetchSessionTopicIdError,
    IneligibleReplica,
    NewLeaderElected,
    OffsetMovedToTieredStorage,
    FencedMemberEpoch,
    UnreleasedInstanceId,
    UnsupportedAssignor,
    StaleMemberEpoch,
    MismatchedEndpointType,
    UnsupportedEndpointType,
    UnknownControllerId,
    UnknownSubscriptionId,
    TelemetryTooLarge,
    InvalidRegistration,
    InvalidRegularExpression,
}

/// Gives a protocol enum both directions of its wire mapping from one table,
/// as [`ErrorCode`] has, so that what is decoded cannot disagree with what is
/// encoded.
macro_rules! wire_codes {
    ($enum:ident as $int:ty { $($variant:ident = $code:literal,)+ }) => {
        impl $enum {
            const fn from_wire(code: $int) -> Option<Self> {
                match code {
                    $($code => Some(Self::$variant),)+
                    _ => None,
                }
            }

            const fn wire_code(&self) -> $int {
                match self {
                    $(Self::$variant => $code,)+
                }
            }
        }
    };
}

#[derive(
    Clone, Copy, Debug, Default, Deserialize, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize,
)]
/// The fetch isolation level.
pub enum IsolationLevel {
    #[default]
    ReadUncommitted,
    ReadCommitted,
}

wire_codes! {
    IsolationLevel as i8 {
        ReadUncommitted = 0,
        ReadCommitted = 1,
    }
}

impl TryFrom<i8> for IsolationLevel {
    type Error = Error;

    fn try_from(value: i8) -> Result<Self, Self::Error> {
        Self::from_wire(value).ok_or(Error::InvalidIsolationLevel(value))
    }
}

impl From<IsolationLevel> for i8 {
    fn from(value: IsolationLevel) -> Self {
        value.wire_code()
    }
}

impl From<&IsolationLevel> for i8 {
    fn from(value: &IsolationLevel) -> Self {
        value.wire_code()
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
/// Produce message acknowledgement.
pub enum Ack {
    None,
    Leader,
    FullIsr,
}

impl Ack {
    const FULL_ISR: i16 = -1;
    const NONE: i16 = 0;
    const LEADER: i16 = 1;
}

impl From<Ack> for i16 {
    fn from(value: Ack) -> Self {
        match value {
            Ack::None => Ack::NONE,
            Ack::Leader => Ack::LEADER,
            Ack::FullIsr => Ack::FULL_ISR,
        }
    }
}

impl TryFrom<i16> for Ack {
    type Error = Error;

    fn try_from(value: i16) -> Result<Self, Self::Error> {
        [Self::None, Self::Leader, Self::FullIsr]
            .into_iter()
            .find(|&ack| i16::from(ack) == value)
            .ok_or(Error::InvalidAckValue(value))
    }
}

#[derive(Clone, Debug, Default, Deserialize, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize)]
/// The timestamp type.
pub enum TimestampType {
    #[default]
    CreateTime,
    LogAppendTime,
}

impl TimestampType {
    const TIMESTAMP_TYPE_BITMASK: i16 = 8;
}

impl From<i16> for TimestampType {
    fn from(value: i16) -> Self {
        if value & Self::TIMESTAMP_TYPE_BITMASK == 0 {
            Self::CreateTime
        } else {
            Self::LogAppendTime
        }
    }
}

impl From<TimestampType> for i16 {
    fn from(value: TimestampType) -> Self {
        match value {
            TimestampType::LogAppendTime => TimestampType::TIMESTAMP_TYPE_BITMASK,
            TimestampType::CreateTime => 0,
        }
    }
}

#[derive(Clone, Debug, Default, Deserialize, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize)]
/// Kafka message compression types.
pub enum Compression {
    #[default]
    None,
    Gzip,
    Snappy,
    Lz4,
    Zstd,
}

wire_codes! {
    Compression as i16 {
        None = 0,
        Gzip = 1,
        Snappy = 2,
        Lz4 = 3,
        Zstd = 4,
    }
}

impl TryFrom<i16> for Compression {
    type Error = Error;

    fn try_from(value: i16) -> Result<Self, Self::Error> {
        let codec = value & 0b111;
        Self::from_wire(codec).ok_or(Error::UnknownCompressionType(codec))
    }
}

impl From<Compression> for i16 {
    fn from(value: Compression) -> Self {
        value.wire_code()
    }
}

/// What snappy-java writes ahead of its framed stream, the form a Java
/// producer's snappy batches arrive in.
const XERIAL_MAGIC: &[u8; 8] = b"\x82SNAPPY\0";

/// Decompresses a snappy batch, raw or framed by snappy-java.
///
/// The framing is [`XERIAL_MAGIC`], a version and a compatible version, then
/// one or more blocks, each a raw snappy block behind its length. snappy-java
/// cuts a block every 32 KiB of input, so a Java producer's batch larger than
/// that arrives as several. See
/// <https://github.com/xerial/snappy-java/tree/master?tab=readme-ov-file#compatibility-notes>.
fn unsnap(compressed: &[u8]) -> Result<Bytes> {
    let mut decoder = snap::raw::Decoder::new();

    let Some(mut framed) = compressed.strip_prefix(XERIAL_MAGIC) else {
        return Ok(decoder.decompress_vec(compressed)?.into());
    };

    let version = framed.try_get_i32()?;
    let compatible_version = framed.try_get_i32()?;
    debug!(version, compatible_version);

    let mut inflated = Vec::new();
    while framed.has_remaining() {
        let length = usize::try_from(framed.try_get_i32()?)?;
        let (block, rest) = framed.split_at_checked(length).ok_or(TryGetError {
            requested: length,
            available: framed.len(),
        })?;
        inflated.extend(decoder.decompress_vec(block)?);
        framed = rest;
    }
    Ok(inflated.into())
}

impl Compression {
    fn inflator(&self, mut deflated: impl BufRead + 'static) -> Result<Box<dyn Read>> {
        Ok(match self {
            Self::None => Box::new(deflated),
            Self::Gzip => Box::new(GzDecoder::new(deflated)),
            Self::Snappy => {
                let mut compressed = Vec::new();
                _ = deflated.read_to_end(&mut compressed)?;
                let inflated = unsnap(&compressed).inspect_err(|err| error!(?err))?;
                Box::new(inflated.reader())
            }
            Self::Lz4 => Box::new(lz4::Decoder::new(deflated)?),
            Self::Zstd => Box::new(zstd::stream::read::Decoder::with_buffer(deflated)?),
        })
    }
}

#[derive(Clone, Debug, Default, Deserialize, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize)]
/// The produce batch attributes.
pub struct BatchAttribute {
    pub compression: Compression,
    pub timestamp: TimestampType,
    pub transaction: bool,
    pub control: bool,
    pub delete_horizon: bool,
}

impl BatchAttribute {
    const TRANSACTION_BITMASK: i16 = 16;
    const CONTROL_BITMASK: i16 = 32;
    const DELETE_HORIZON_BITMASK: i16 = 64;

    pub fn compression(self, compression: Compression) -> Self {
        Self {
            compression,
            ..self
        }
    }

    pub fn timestamp(self, timestamp: TimestampType) -> Self {
        Self { timestamp, ..self }
    }

    pub fn transaction(self, transaction: bool) -> Self {
        Self {
            transaction,
            ..self
        }
    }

    pub fn control(self, control: bool) -> Self {
        Self { control, ..self }
    }

    pub fn delete_horizon(self, delete_horizon: bool) -> Self {
        Self {
            delete_horizon,
            ..self
        }
    }
}

impl From<BatchAttribute> for i16 {
    fn from(value: BatchAttribute) -> Self {
        let flags = [
            (value.transaction, BatchAttribute::TRANSACTION_BITMASK),
            (value.control, BatchAttribute::CONTROL_BITMASK),
            (value.delete_horizon, BatchAttribute::DELETE_HORIZON_BITMASK),
        ];
        let codec_and_timestamp = i16::from(value.compression) | i16::from(value.timestamp);

        flags
            .into_iter()
            .filter(|&(set, _)| set)
            .fold(codec_and_timestamp, |attributes, (_, mask)| {
                attributes | mask
            })
    }
}

impl TryFrom<i16> for BatchAttribute {
    type Error = Error;

    fn try_from(value: i16) -> Result<Self, Self::Error> {
        let set = |mask: i16| value & mask == mask;

        Ok(Self {
            compression: Compression::try_from(value)?,
            timestamp: TimestampType::from(value),
            transaction: set(Self::TRANSACTION_BITMASK),
            control: set(Self::CONTROL_BITMASK),
            delete_horizon: set(Self::DELETE_HORIZON_BITMASK),
        })
    }
}

/// Reads a control record's key or value, which no message frames, so there
/// is no API key or version to read it against.
fn decode_marker<T: DeserializeOwned>(encoded: Bytes) -> Result<T> {
    let mut reader = encoded.reader();
    T::deserialize(&mut Decoder::new(&mut reader))
}

/// Writes a control record's key or value; see [`decode_marker`].
fn encode_marker<T: ByteSize + Serialize>(marker: &T) -> Result<Bytes> {
    let mut encoder = Encoder::new(BytesMut::with_capacity(marker.size_in_bytes()?));
    marker.serialize(&mut encoder)?;
    Ok(encoder.into())
}

#[derive(Clone, Debug, Default, Deserialize, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize)]
/// The control batch marker.
pub struct ControlBatch {
    pub version: i16,
    pub r#type: i16,
}

impl ByteSize for ControlBatch {
    fn size_in_bytes(&self) -> Result<usize> {
        let Self { version, r#type } = self;
        Ok(size_of_val(version) + size_of_val(r#type))
    }
}

impl ControlBatch {
    const ABORT: i16 = 0;
    const COMMIT: i16 = 1;

    pub fn is_abort(&self) -> bool {
        matches!(self.r#type, Self::ABORT)
    }

    pub fn is_commit(&self) -> bool {
        matches!(self.r#type, Self::COMMIT)
    }

    pub fn version(self, version: i16) -> Self {
        Self { version, ..self }
    }

    pub fn commit(self) -> Self {
        Self {
            r#type: Self::COMMIT,
            ..self
        }
    }

    pub fn abort(self) -> Self {
        Self {
            r#type: Self::ABORT,
            ..self
        }
    }
}

impl TryFrom<Bytes> for ControlBatch {
    type Error = Error;

    fn try_from(value: Bytes) -> Result<Self, Self::Error> {
        decode_marker(value)
    }
}

impl TryFrom<ControlBatch> for Bytes {
    type Error = Error;

    fn try_from(value: ControlBatch) -> Result<Self, Self::Error> {
        encode_marker(&value)
    }
}

#[derive(Clone, Debug, Default, Deserialize, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize)]
/// An end transaction marker.
pub struct EndTransactionMarker {
    pub version: i16,
    pub coordinator_epoch: i32,
}

impl ByteSize for EndTransactionMarker {
    fn size_in_bytes(&self) -> Result<usize> {
        let Self {
            version,
            coordinator_epoch,
        } = self;
        Ok(size_of_val(version) + size_of_val(coordinator_epoch))
    }
}

impl TryFrom<Bytes> for EndTransactionMarker {
    type Error = Error;

    fn try_from(value: Bytes) -> Result<Self, Self::Error> {
        decode_marker(value)
    }
}

impl TryFrom<EndTransactionMarker> for Bytes {
    type Error = Error;

    fn try_from(value: EndTransactionMarker) -> Result<Self, Self::Error> {
        encode_marker(&value)
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, Hash, Ord, PartialEq, PartialOrd)]
/// The endpoint type.
pub enum EndpointType {
    #[default]
    Unknown,
    Broker,
    Controller,
}

wire_codes! {
    EndpointType as i8 {
        Unknown = 0,
        Broker = 1,
        Controller = 2,
    }
}

impl From<i8> for EndpointType {
    fn from(value: i8) -> Self {
        Self::from_wire(value).unwrap_or(Self::Unknown)
    }
}

impl From<EndpointType> for i8 {
    fn from(value: EndpointType) -> Self {
        value.wire_code()
    }
}

/// The coordinator type.
pub enum CoordinatorType {
    Group,
    Transaction,
    Share,
}

wire_codes! {
    CoordinatorType as i8 {
        Group = 0,
        Transaction = 1,
        Share = 2,
    }
}

impl TryFrom<i8> for CoordinatorType {
    type Error = Error;

    fn try_from(value: i8) -> Result<Self, Self::Error> {
        Self::from_wire(value).ok_or(Error::InvalidCoordinatorType(value))
    }
}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
/// What type of resource is the configuration describing.
pub enum ConfigResource {
    Group,
    ClientMetric,
    BrokerLogger,
    Broker,
    Topic,
    Unknown,
}

wire_codes! {
    ConfigResource as i8 {
        Unknown = 0,
        Topic = 2,
        Broker = 4,
        BrokerLogger = 8,
        ClientMetric = 16,
        Group = 32,
    }
}

impl From<i8> for ConfigResource {
    fn from(value: i8) -> Self {
        Self::from_wire(value).unwrap_or(Self::Unknown)
    }
}

impl From<CoordinatorType> for i8 {
    fn from(value: CoordinatorType) -> Self {
        value.wire_code()
    }
}

impl From<ConfigResource> for i8 {
    fn from(value: ConfigResource) -> Self {
        value.wire_code()
    }
}

impl From<ConfigResource> for i32 {
    fn from(value: ConfigResource) -> Self {
        value.wire_code().into()
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, Hash, Ord, PartialEq, PartialOrd)]
/// The type of configuration.
pub enum ConfigType {
    #[default]
    Unknown,
    Boolean,
    String,
    Int,
    Short,
    Long,
    Double,
    List,
    Class,
    Password,
}

wire_codes! {
    ConfigType as i8 {
        Unknown = 0,
        Boolean = 1,
        String = 2,
        Int = 3,
        Short = 4,
        Long = 5,
        Double = 6,
        List = 7,
        Class = 8,
        Password = 9,
    }
}

impl From<i8> for ConfigType {
    fn from(value: i8) -> Self {
        Self::from_wire(value).unwrap_or(Self::Unknown)
    }
}

impl From<ConfigType> for i8 {
    fn from(value: ConfigType) -> i8 {
        value.wire_code()
    }
}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
/// From which source was the configuration provided.
pub enum ConfigSource {
    DynamicTopicConfig,
    DynamicBrokerLoggerConfig,
    DynamicBrokerConfig,
    DynamicDefaultBrokerConfig,
    DynamicClientMetricsConfig,
    DynamicGroupConfig,
    StaticBrokerConfig,
    DefaultConfig,
    Unknown,
}

wire_codes! {
    ConfigSource as i8 {
        Unknown = 0,
        DynamicTopicConfig = 1,
        DynamicBrokerConfig = 2,
        DynamicDefaultBrokerConfig = 3,
        StaticBrokerConfig = 4,
        DefaultConfig = 5,
        DynamicBrokerLoggerConfig = 6,
        DynamicClientMetricsConfig = 7,
        DynamicGroupConfig = 8,
    }
}

impl From<i8> for ConfigSource {
    fn from(value: i8) -> Self {
        Self::from_wire(value).unwrap_or(Self::Unknown)
    }
}

impl From<ConfigSource> for i8 {
    fn from(value: ConfigSource) -> i8 {
        value.wire_code()
    }
}

/// The configuration operation type.
pub enum OpType {
    Set,
    Delete,
    Append,
    Subtract,
}

wire_codes! {
    OpType as i8 {
        Set = 0,
        Delete = 1,
        Append = 2,
        Subtract = 3,
    }
}

impl TryFrom<i8> for OpType {
    type Error = Error;

    fn try_from(value: i8) -> Result<Self, Self::Error> {
        Self::from_wire(value).ok_or(Error::InvalidOpType(value))
    }
}

impl From<OpType> for i8 {
    fn from(value: OpType) -> Self {
        value.wire_code()
    }
}

/// convert a Kafka timestamp into system time
pub fn to_system_time(timestamp: i64) -> Result<SystemTime> {
    let since_epoch = Duration::from_millis(u64::try_from(timestamp)?);
    Ok(SystemTime::UNIX_EPOCH + since_epoch)
}

/// convert system time into a kafka timestamp
pub fn to_timestamp(system_time: &SystemTime) -> Result<i64> {
    let since_epoch = system_time.duration_since(SystemTime::UNIX_EPOCH)?;
    i64::try_from(since_epoch.as_millis()).map_err(Into::into)
}

/// List Offset
///
/// An enumeration of offset request types, with conversion from/to an i64 protocol representation.
///
#[derive(Copy, Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum ListOffset {
    Earliest,
    Latest,
    Timestamp(SystemTime),
}

impl ListOffset {
    const EARLIEST_OFFSET: i64 = -2;
    const LATEST_OFFSET: i64 = -1;
}

impl TryFrom<ListOffset> for i64 {
    type Error = Error;

    fn try_from(value: ListOffset) -> Result<Self, Self::Error> {
        match value {
            ListOffset::Timestamp(at) => to_timestamp(&at),
            ListOffset::Latest => Ok(ListOffset::LATEST_OFFSET),
            ListOffset::Earliest => Ok(ListOffset::EARLIEST_OFFSET),
        }
    }
}

impl TryFrom<i64> for ListOffset {
    type Error = Error;

    fn try_from(value: i64) -> Result<Self, Self::Error> {
        Ok(match value {
            Self::LATEST_OFFSET => Self::Latest,
            Self::EARLIEST_OFFSET => Self::Earliest,
            millis => Self::Timestamp(to_system_time(millis)?),
        })
    }
}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum ScramMechanism {
    Scram256,
    Scram512,
}

wire_codes! {
    ScramMechanism as i8 {
        Scram256 = 1,
        Scram512 = 2,
    }
}

impl FromStr for ScramMechanism {
    type Err = Error;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        let mechanism = match s {
            "SCRAM-SHA-256" => Self::Scram256,
            "SCRAM-SHA-512" => Self::Scram512,
            unknown => return Err(Error::ParseScram(unknown.into())),
        };
        Ok(mechanism)
    }
}

impl TryFrom<i8> for ScramMechanism {
    type Error = Error;

    fn try_from(value: i8) -> std::result::Result<Self, Self::Error> {
        Self::from_wire(value).ok_or(Error::UnknownScramMechanism(value))
    }
}

impl From<ScramMechanism> for i32 {
    fn from(value: ScramMechanism) -> Self {
        value.wire_code().into()
    }
}

impl From<ScramMechanism> for i8 {
    fn from(value: ScramMechanism) -> Self {
        value.wire_code()
    }
}

pub trait Encode {
    fn encode(&self) -> Result<Bytes>;
}

pub trait Decode: Sized {
    fn decode(encoded: &mut Bytes) -> Result<Self>;
}

#[cfg(test)]
mod tests {
    use std::thread::sleep;

    use super::*;

    #[test]
    fn frame_elapsed_millis() {
        let start = SystemTime::now();
        sleep(Duration::from_millis(6));
        assert!(Frame::elapsed_millis(start) >= 6);
    }

    #[test]
    fn batch_attribute() {
        let attributes = [
            (0, BatchAttribute::default()),
            (0, BatchAttribute::default().compression(Compression::None)),
            (1, BatchAttribute::default().compression(Compression::Gzip)),
            (
                2,
                BatchAttribute::default().compression(Compression::Snappy),
            ),
            (3, BatchAttribute::default().compression(Compression::Lz4)),
            (4, BatchAttribute::default().compression(Compression::Zstd)),
            (
                8,
                BatchAttribute::default().timestamp(TimestampType::LogAppendTime),
            ),
            (16, BatchAttribute::default().transaction(true)),
            (32, BatchAttribute::default().control(true)),
            (64, BatchAttribute::default().delete_horizon(true)),
        ];

        for (encoded, attribute) in attributes {
            assert_eq!(encoded, i16::from(attribute.clone()));
            assert_eq!(attribute, BatchAttribute::try_from(encoded).unwrap());
        }
    }

    #[test]
    fn reset_compression() -> Result<()> {
        let gzip = i16::from(BatchAttribute::default().compression(Compression::Gzip));
        assert_eq!(
            Compression::Gzip,
            BatchAttribute::try_from(gzip)?.compression
        );

        let reset = i16::from(BatchAttribute::try_from(gzip)?.compression(Compression::None));
        assert_eq!(
            Compression::None,
            BatchAttribute::try_from(reset)?.compression
        );

        Ok(())
    }

    #[test]
    fn error_code_round_trips_its_wire_code() -> Result<()> {
        for code in (-1..=119).chain([128]) {
            assert_eq!(code, i16::from(ErrorCode::try_from(code)?));
        }

        for unknown in [-2, 120, 127, 129] {
            assert!(matches!(
                ErrorCode::try_from(unknown),
                Err(Error::UnknownApiErrorCode(code)) if code == unknown
            ));
        }

        assert_eq!("No error.", ErrorCode::None.to_string());
        Ok(())
    }

    #[test]
    fn wire_codes_round_trip() -> Result<()> {
        for code in i8::MIN..=i8::MAX {
            if let Ok(level) = IsolationLevel::try_from(code) {
                assert_eq!(code, i8::from(level));
            }
            if let Ok(coordinator) = CoordinatorType::try_from(code) {
                assert_eq!(code, i8::from(coordinator));
            }
            if let Ok(op) = OpType::try_from(code) {
                assert_eq!(code, i8::from(op));
            }
            if let Ok(mechanism) = ScramMechanism::try_from(code) {
                assert_eq!(code, i8::from(mechanism));
            }
        }

        assert_eq!(32, i32::from(ConfigResource::from(32)));
        assert_eq!(ConfigResource::Unknown, ConfigResource::from(3));
        assert_eq!(
            ConfigSource::DynamicBrokerLoggerConfig,
            ConfigSource::from(6)
        );
        assert_eq!(ConfigType::Password, ConfigType::from(9));
        assert_eq!(EndpointType::Unknown, EndpointType::from(-1));
        assert_eq!(Ack::FullIsr, Ack::try_from(-1)?);
        assert!(Ack::try_from(2).is_err());
        Ok(())
    }

    #[test]
    fn list_offset() -> Result<()> {
        assert_eq!(ListOffset::Earliest, ListOffset::try_from(-2)?);
        assert_eq!(ListOffset::Latest, ListOffset::try_from(-1)?);
        assert!(ListOffset::try_from(-3).is_err());

        let at = ListOffset::try_from(1_700_000_000_000)?;
        assert_eq!(1_700_000_000_000, i64::try_from(at)?);
        Ok(())
    }

    #[test]
    fn markers_round_trip() -> Result<()> {
        let commit = ControlBatch::default().commit();
        let encoded = Bytes::try_from(commit.clone())?;
        assert_eq!(&[0, 0, 0, 1][..], &encoded[..]);
        assert!(ControlBatch::try_from(encoded)?.is_commit());

        let marker = EndTransactionMarker {
            version: 0,
            coordinator_epoch: 6,
        };
        let encoded = Bytes::try_from(marker.clone())?;
        assert_eq!(marker, EndTransactionMarker::try_from(encoded)?);
        Ok(())
    }

    fn inflate(compression: Compression, deflated: &'static [u8]) -> Result<Vec<u8>> {
        let mut inflated = Vec::new();
        _ = compression.inflator(deflated)?.read_to_end(&mut inflated)?;
        Ok(inflated)
    }

    #[test]
    fn snappy_raw_and_xerial_framed() -> Result<()> {
        let records = b"records, records and records".repeat(4);
        let block = snap::raw::Encoder::new().compress_vec(&records)?;

        let raw = Vec::leak(block.clone());
        assert_eq!(records, inflate(Compression::Snappy, raw)?);

        let mut framed = XERIAL_MAGIC.to_vec();
        framed.extend(1i32.to_be_bytes());
        framed.extend(1i32.to_be_bytes());
        framed.extend(i32::try_from(block.len())?.to_be_bytes());
        framed.extend(block);
        assert_eq!(records, inflate(Compression::Snappy, Vec::leak(framed))?);
        Ok(())
    }

    #[test]
    fn xerial_framed_in_more_than_one_block() -> Result<()> {
        let first = b"the first 32 KiB block".repeat(3);
        let second = b"and the block after it".repeat(2);

        let mut framed = XERIAL_MAGIC.to_vec();
        framed.extend(1i32.to_be_bytes());
        framed.extend(1i32.to_be_bytes());
        for block in [&first, &second] {
            let compressed = snap::raw::Encoder::new().compress_vec(block)?;
            framed.extend(i32::try_from(compressed.len())?.to_be_bytes());
            framed.extend(compressed);
        }

        assert_eq!(
            [first, second].concat(),
            inflate(Compression::Snappy, Vec::leak(framed))?
        );
        Ok(())
    }

    #[test]
    fn truncated_xerial_header_is_an_error_not_a_panic() {
        assert!(inflate(Compression::Snappy, b"\x82SNAPPY\0").is_err());
        assert!(inflate(Compression::Snappy, b"\x82SNAPPY\0\0\0\0\x01\0\0\0\x01\0\0").is_err());
        assert!(
            inflate(
                Compression::Snappy,
                b"\x82SNAPPY\0\0\0\0\x01\0\0\0\x01\0\0\0\x09\x02"
            )
            .is_err()
        );
        assert!(
            inflate(
                Compression::Snappy,
                b"\x82SNAPPY\0\0\0\0\x01\0\0\0\x01\xff\xff\xff\xff"
            )
            .is_err()
        );
    }
}

include!(concat!(env!("OUT_DIR"), "/generate.rs"));
