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

use crate::{Error, Result, RootMessageMeta};
use bytes::{Buf, Bytes};
use kodansu_model::{FieldMeta, MessageMeta};
use serde::{
    Deserializer,
    de::{DeserializeSeed, EnumAccess, SeqAccess, VariantAccess, Visitor},
};
use std::{any::type_name, collections::VecDeque, fmt, io::Read, str::from_utf8};
use tracing::{debug, warn};

const MESSAGE_MAX_SIZE: usize = 1024 * 1024 * 1024;

const PARSE_DEPTH: usize = 6;

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
enum Kind {
    Request,
    Response,
}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
enum Container {
    Struct {
        name: &'static str,
        fields: &'static [&'static str],
    },

    Enum {
        name: &'static str,
        variants: &'static [&'static str],
    },
}

impl Container {
    fn name(&self) -> &'static str {
        let (Self::Struct { name, .. } | Self::Enum { name, .. }) = *self;
        name
    }
}

/// Deserialize the Kafka protocol into the serde data model.
pub struct Decoder<'de> {
    reader: &'de mut dyn Read,
    containers: VecDeque<Container>,
    field: Option<&'static str>,
    kind: Option<Kind>,
    api_key: Option<i16>,
    api_version: Option<i16>,
    meta: Meta,
    length: Option<usize>,
    in_seq_of_primitive: bool,
    path: VecDeque<&'static str>,
    in_records: bool,
    message_max_size: Option<usize>,
}

#[derive(Clone, Debug, Default, Eq, Hash, Ord, PartialEq, PartialOrd)]
struct FieldLookup(&'static [(&'static str, &'static FieldMeta)]);

impl From<&'static [(&'static str, &'static FieldMeta)]> for FieldLookup {
    fn from(value: &'static [(&'static str, &'static FieldMeta)]) -> Self {
        Self(value)
    }
}

impl FieldLookup {
    #[must_use]
    pub(crate) fn field(&self, name: &str) -> Option<&'static FieldMeta> {
        let Self(fields) = self;
        fields
            .iter()
            .find_map(|&(found, meta)| (found == name).then_some(meta))
    }
}

#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
struct Meta {
    message: Option<&'static MessageMeta>,
    structures: Option<Vec<(&'static str, &'static FieldMeta)>>,
    field: Option<&'static FieldMeta>,
    parse: VecDeque<FieldLookup>,
}

impl Default for Meta {
    fn default() -> Self {
        let parse = VecDeque::with_capacity(PARSE_DEPTH);
        Self {
            message: None,
            structures: None,
            field: None,
            parse,
        }
    }
}

impl Meta {
    /// Makes `message` the schema every field from here on is read against.
    fn enter(&mut self, message: &'static MessageMeta) {
        self.message = Some(message);
        self.structures = Some(message.structures());
        self.parse.push_front(message.fields.into());
    }
}

/// The error for a form the wire format cannot carry.
fn unexpected<T: ?Sized>() -> Error {
    Error::UnexpectedType(type_name::<T>().into())
}

/// [`unexpected`], with what the caller named the form in front.
fn unexpected_as<T: ?Sized>(named: impl fmt::Display) -> Error {
    Error::UnexpectedType(format!("{named}:{}", type_name::<T>()))
}

/// The two kinds of fixed-width length prefix outside a flexible version.
#[derive(Clone, Copy)]
enum Width {
    Short,
    Long,
}

impl<'de> Decoder<'de> {
    pub fn new(reader: &'de mut dyn Read) -> Self {
        Self::with(reader, None, None, None, Meta::default())
    }

    pub(crate) fn request(reader: &'de mut dyn Read) -> Self {
        Self::with(reader, Some(Kind::Request), None, None, Meta::default())
    }

    pub(crate) fn response(reader: &'de mut dyn Read, api_key: i16, api_version: i16) -> Self {
        let mut meta = Meta::default();
        if let Some(&message) = RootMessageMeta::messages().responses().get(&api_key) {
            meta.enter(message);
        }
        let kind = Some(Kind::Response);
        Self::with(reader, kind, Some(api_key), Some(api_version), meta)
    }

    fn with(
        reader: &'de mut dyn Read,
        kind: Option<Kind>,
        api_key: Option<i16>,
        api_version: Option<i16>,
        meta: Meta,
    ) -> Self {
        Self {
            reader,
            containers: VecDeque::with_capacity(PARSE_DEPTH),
            field: None,
            kind,
            api_key,
            api_version,
            meta,
            length: None,
            in_seq_of_primitive: false,
            path: VecDeque::with_capacity(PARSE_DEPTH),
            in_records: false,
            message_max_size: None,
        }
    }

    /// The field being read, outermost first: `topics.partitions.index`.
    #[must_use]
    fn field_name(&self) -> String {
        let outermost_first: Vec<_> = self.path.iter().rev().copied().collect();
        outermost_first.join(".")
    }

    fn in_header(&self) -> bool {
        self.containers.front().map(Container::name) == Some("HeaderMezzanine")
    }

    fn is_client_id(&self) -> bool {
        self.field == Some("client_id")
    }

    #[must_use]
    fn is_flexible(&self) -> bool {
        let fixed_in_header = match self.kind {
            Some(Kind::Request) => self.is_client_id(),
            Some(Kind::Response) => self.api_key == Some(18),
            None => false,
        };

        if self.in_header() && fixed_in_header {
            return false;
        }

        match (self.meta.message, self.api_version) {
            (Some(message), Some(api_version)) => message.is_flexible(api_version),
            _ => false,
        }
    }

    #[must_use]
    fn is_valid(&self) -> bool {
        match (self.meta.field, self.api_version) {
            (Some(field), Some(api_version)) => field.version.within(api_version),
            _ => true,
        }
    }

    fn is_nullable(&self) -> bool {
        match (self.meta.field, self.api_version) {
            (Some(field), Some(api_version)) => field.is_nullable(api_version),
            _ => false,
        }
    }

    #[must_use]
    fn is_sequence(&self) -> bool {
        self.meta
            .field
            .is_some_and(|field| field.kind.is_sequence())
    }

    #[must_use]
    fn is_structure(&self) -> bool {
        self.meta.field.is_some_and(FieldMeta::is_structure)
    }

    fn is_records(&self) -> bool {
        self.meta.field.is_some_and(|field| field.kind.is_records())
    }

    #[must_use]
    fn is_string(&self) -> bool {
        let header = self.in_header() && self.is_client_id();
        header || self.meta.field.is_some_and(|field| field.kind.is_string())
    }

    fn is_seq_of_primitive(&self) -> bool {
        self.meta.field.is_some_and(|field| {
            field
                .kind
                .kind_of_sequence()
                .is_some_and(|element| element.is_primitive())
        })
    }

    /// A string, or an element of an array of strings, carries an `i16`
    /// length outside a flexible version; everything else an `i32`.
    fn width(&self) -> Width {
        let element_is_string = self.in_seq_of_primitive
            && self.meta.field.is_some_and(|field| {
                field
                    .kind
                    .kind_of_sequence()
                    .is_some_and(|element| element.is_string())
            });

        if self.is_string() || element_is_string {
            Width::Short
        } else {
            Width::Long
        }
    }

    fn max_size(&self) -> usize {
        self.message_max_size.unwrap_or(MESSAGE_MAX_SIZE)
    }

    fn fixed<const N: usize>(&mut self) -> Result<[u8; N]> {
        let mut buf = [0u8; N];
        self.reader.read_exact(&mut buf)?;
        Ok(buf)
    }

    /// Reads `length` bytes, refusing a length past the maximum message size
    /// before anything is allocated for it.
    fn octets(&mut self, length: usize) -> Result<Vec<u8>> {
        if length > self.max_size() {
            return Err(Error::MessageMaxSizeExceeded(length));
        }

        let mut buf = vec![0u8; length];
        self.reader.read_exact(&mut buf)?;
        Ok(buf)
    }

    fn decoded(&self, value: &dyn fmt::Debug) {
        debug!(field = self.field_name(), ?value);
    }

    /// The unsigned varint of a flexible version's length, which is the
    /// length plus one.
    fn compact_length(&mut self) -> Result<u32> {
        self.unsigned_varint()?
            .checked_sub(1)
            .ok_or(Error::Overflow)
    }

    /// The length of a byte array: compact when flexible, otherwise a `u32`.
    fn bytes_length(&mut self) -> Result<usize> {
        let length = if self.is_flexible() {
            self.compact_length()?
        } else {
            u32::from_be_bytes(self.fixed()?)
        };
        usize::try_from(length).map_err(Into::into)
    }

    /// The length of a nullable string or array, `None` when it is null: a
    /// zero varint when flexible, otherwise `-1` at `width`.
    fn nullable_length(&mut self, width: Width) -> Result<Option<usize>> {
        if self.is_flexible() {
            return match self.unsigned_varint()? {
                0 => Ok(None),
                length => usize::try_from(length - 1).map(Some).map_err(Into::into),
            };
        }

        let length = match width {
            Width::Short => i32::from(i16::from_be_bytes(self.fixed()?)),
            Width::Long => i32::from_be_bytes(self.fixed()?),
        };
        debug!(length);

        if length == -1 {
            Ok(None)
        } else {
            usize::try_from(length).map(Some).map_err(Into::into)
        }
    }

    fn read_mandatory_non_nullable_length(&mut self) -> Result<()> {
        // An element of a nullable array of strings is itself a non-nullable
        // string: the nullability is the array's. Reading it as nullable left
        // `ConsumerGroupHeartbeat`'s `SubscribedTopicNames` undecodable (#612).
        let nullable = self.is_nullable() && !self.in_seq_of_primitive;

        if self.in_header() || nullable || !self.is_valid() {
            return Ok(());
        }

        let length = if self.is_flexible() {
            usize::try_from(self.compact_length()?)?
        } else {
            match self.width() {
                Width::Short => usize::try_from(i16::from_be_bytes(self.fixed()?))?,
                Width::Long => usize::try_from(i32::from_be_bytes(self.fixed()?))?,
            }
        };

        debug!(field = self.field_name(), length);
        self.length = Some(length);
        Ok(())
    }

    /// Reads up to five bytes, low seven bits first. A sixth is read and then
    /// refused, and bits past the thirty-second are dropped.
    fn unsigned_varint(&mut self) -> Result<u32> {
        const CONTINUATION: u8 = 0b1000_0000;
        const PAYLOAD: u8 = 0b0111_1111;

        let mut value = 0u32;

        for shift in (0..).step_by(7) {
            let [byte] = self.fixed()?;

            if shift >= u32::BITS {
                return Err(Error::Overflow);
            }

            value |= u32::from(byte & PAYLOAD) << shift;

            if byte & CONTINUATION == 0 {
                break;
            }
        }

        Ok(value)
    }

    /// Records the request header's API key and version as they go past,
    /// loading the request's schema from the key.
    fn header_i16(&mut self, value: i16) {
        let request_header = matches!(
            self.containers.front(),
            Some(Container::Struct {
                name: "HeaderMezzanine",
                ..
            })
        );

        if !request_header {
            return;
        }

        match self.field {
            Some("api_key") => {
                self.api_key = Some(value);

                if let Some(&message) = RootMessageMeta::messages().requests().get(&value) {
                    self.meta.enter(message);
                }
            }

            Some("api_version") => self.api_version = Some(value),

            _ => (),
        }
    }

    fn structure(&self, name: &str) -> Option<&'static FieldMeta> {
        self.meta
            .structures
            .iter()
            .flatten()
            .find_map(|&(found, meta)| (found == name).then_some(meta))
    }

    /// Visits a struct with `lookup` resolving its fields.
    fn nested<V>(
        &mut self,
        lookup: FieldLookup,
        name: &'static str,
        fields: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value>
    where
        V: Visitor<'de>,
    {
        self.meta.parse.push_front(lookup);
        let outcome = visitor.visit_seq(Struct::new(self, name, fields));
        _ = self.meta.parse.pop_front();
        outcome
    }
}

/// The frame and the header are structs the message metadata does not list.
fn is_envelope(name: &str) -> bool {
    matches!(name, "Frame" | "HeaderMezzanine")
}

impl fmt::Debug for Decoder<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Self").finish()
    }
}

impl<'de> Deserializer<'de> for &mut Decoder<'de> {
    type Error = Error;

    fn deserialize_any<V>(self, visitor: V) -> Result<V::Value, Self::Error>
    where
        V: Visitor<'de>,
    {
        Err(unexpected::<V::Value>())
    }

    fn deserialize_bool<V>(self, visitor: V) -> Result<V::Value, Self::Error>
    where
        V: Visitor<'de>,
    {
        let [byte] = self.fixed()?;
        let v = byte != 0;
        self.decoded(&v);
        visitor.visit_bool(v)
    }

    fn deserialize_i8<V>(self, visitor: V) -> Result<V::Value, Self::Error>
    where
        V: Visitor<'de>,
    {
        let v = i8::from_be_bytes(self.fixed()?);
        self.decoded(&v);
        visitor.visit_i8(v)
    }

    fn deserialize_i16<V>(self, visitor: V) -> Result<V::Value, Self::Error>
    where
        V: Visitor<'de>,
    {
        let v = i16::from_be_bytes(self.fixed()?);
        self.header_i16(v);
        self.decoded(&v);
        visitor.visit_i16(v)
    }

    fn deserialize_i32<V>(self, visitor: V) -> Result<V::Value, Self::Error>
    where
        V: Visitor<'de>,
    {
        let v = i32::from_be_bytes(self.fixed()?);
        self.decoded(&v);
        visitor.visit_i32(v)
    }

    fn deserialize_i64<V>(self, visitor: V) -> Result<V::Value, Self::Error>
    where
        V: Visitor<'de>,
    {
        let v = i64::from_be_bytes(self.fixed()?);
        self.decoded(&v);
        visitor.visit_i64(v)
    }

    fn deserialize_u8<V>(self, visitor: V) -> Result<V::Value, Self::Error>
    where
        V: Visitor<'de>,
    {
        let v = u8::from_be_bytes(self.fixed()?);
        self.decoded(&v);
        visitor.visit_u8(v)
    }

    fn deserialize_u16<V>(self, visitor: V) -> Result<V::Value, Self::Error>
    where
        V: Visitor<'de>,
    {
        let v = u16::from_be_bytes(self.fixed()?);
        self.decoded(&v);
        visitor.visit_u16(v)
    }

    fn deserialize_u32<V>(self, visitor: V) -> Result<V::Value, Self::Error>
    where
        V: Visitor<'de>,
    {
        let v = u32::from_be_bytes(self.fixed()?);
        self.decoded(&v);
        visitor.visit_u32(v)
    }

    fn deserialize_u64<V>(self, visitor: V) -> Result<V::Value, Self::Error>
    where
        V: Visitor<'de>,
    {
        let v = u64::from_be_bytes(self.fixed()?);
        self.decoded(&v);
        visitor.visit_u64(v)
    }

    fn deserialize_f32<V>(self, visitor: V) -> Result<V::Value, Self::Error>
    where
        V: Visitor<'de>,
    {
        let v = f32::from_be_bytes(self.fixed()?);
        self.decoded(&v);
        visitor.visit_f32(v)
    }

    fn deserialize_f64<V>(self, visitor: V) -> Result<V::Value, Self::Error>
    where
        V: Visitor<'de>,
    {
        let v = f64::from_be_bytes(self.fixed()?);
        self.decoded(&v);
        visitor.visit_f64(v)
    }

    fn deserialize_char<V>(self, visitor: V) -> Result<V::Value, Self::Error>
    where
        V: Visitor<'de>,
    {
        Err(unexpected::<V::Value>())
    }

    fn deserialize_str<V>(self, visitor: V) -> Result<V::Value, Self::Error>
    where
        V: Visitor<'de>,
    {
        self.read_mandatory_non_nullable_length()?;

        let length = self.length.ok_or(Error::StringWithoutLength)?;
        let buf = self.octets(length)?;
        let v = from_utf8(&buf)?;
        self.decoded(&v);
        visitor.visit_str(v)
    }

    fn deserialize_string<V>(self, visitor: V) -> Result<V::Value, Self::Error>
    where
        V: Visitor<'de>,
    {
        if self.length.is_none() {
            self.read_mandatory_non_nullable_length()?;
        }

        let length = self.length.take().ok_or(Error::StringWithoutLength)?;
        let v = String::from_utf8(self.octets(length)?)?;
        self.decoded(&v);
        visitor.visit_string(v)
    }

    fn deserialize_bytes<V>(self, visitor: V) -> Result<V::Value, Self::Error>
    where
        V: Visitor<'de>,
    {
        let length = self.bytes_length()?;
        let buf = self.octets(length)?;
        visitor.visit_bytes(&buf)
    }

    fn deserialize_byte_buf<V>(self, visitor: V) -> Result<V::Value, Self::Error>
    where
        V: Visitor<'de>,
    {
        let length = self.bytes_length()?;
        let buf = self.octets(length)?;
        visitor.visit_byte_buf(buf)
    }

    fn deserialize_option<V>(self, visitor: V) -> Result<V::Value, Self::Error>
    where
        V: Visitor<'de>,
    {
        debug!(
            field = self.field_name(),
            is_flexible = self.is_flexible(),
            is_valid = self.is_valid(),
            is_string = self.is_string(),
            is_sequence = self.is_sequence(),
            is_nullable = self.is_nullable(),
            is_structure = self.is_structure(),
            is_records = self.is_records(),
        );

        if !self.is_valid() {
            self.length = None;
            return visitor.visit_none();
        }

        if self.field == Some("tag_buffer") {
            return if self.is_flexible() {
                self.length = None;
                visitor.visit_some(self)
            } else {
                visitor.visit_none()
            };
        }

        if self.is_records() {
            let length = if self.is_flexible() {
                self.compact_length()?
            } else {
                u32::from_be_bytes(self.fixed()?)
            };
            debug!(length);

            if length == 0 {
                return visitor.visit_none();
            }

            self.length = Some(usize::try_from(length)?);
            self.in_records = true;
            return visitor.visit_some(self);
        }

        let width = if self.is_sequence() {
            Some(Width::Long)
        } else if self.is_string() {
            Some(Width::Short)
        } else {
            None
        };

        if let Some(width) = width {
            self.length = self.nullable_length(width)?;
            return if self.length.is_some() {
                visitor.visit_some(self)
            } else {
                visitor.visit_none()
            };
        }

        if self.is_nullable() && self.is_structure() {
            let [presence] = self.fixed()?;
            if presence.cast_signed() < 0 {
                return visitor.visit_none();
            }
        }

        self.length = None;
        visitor.visit_some(self)
    }

    fn deserialize_unit<V>(self, visitor: V) -> Result<V::Value, Self::Error>
    where
        V: Visitor<'de>,
    {
        Err(unexpected::<V::Value>())
    }

    fn deserialize_unit_struct<V>(
        self,
        name: &'static str,
        visitor: V,
    ) -> Result<V::Value, Self::Error>
    where
        V: Visitor<'de>,
    {
        Err(unexpected_as::<V::Value>(name))
    }

    fn deserialize_newtype_struct<V>(
        self,
        name: &'static str,
        visitor: V,
    ) -> Result<V::Value, Self::Error>
    where
        V: Visitor<'de>,
    {
        visitor.visit_newtype_struct(self)
    }

    fn deserialize_seq<V>(self, visitor: V) -> Result<V::Value, Self::Error>
    where
        V: Visitor<'de>,
    {
        self.in_seq_of_primitive = self.is_seq_of_primitive();
        debug!(
            field = self.field_name(),
            length = self.length,
            in_seq_of_primitive = self.in_seq_of_primitive,
            in_records = self.in_records,
        );

        let length = self.length.take();

        let outcome = match length {
            Some(size_in_bytes) if self.in_records => {
                let encoded = Bytes::from(self.octets(size_in_bytes)?);
                let outcome = visitor.visit_seq(Batch::new(encoded));
                self.in_records = false;
                outcome
            }

            elements => visitor.visit_seq(Seq::new(self, elements)),
        };

        self.in_seq_of_primitive = false;
        outcome
    }

    fn deserialize_tuple<V>(self, len: usize, visitor: V) -> Result<V::Value, Self::Error>
    where
        V: Visitor<'de>,
    {
        visitor.visit_seq(Seq::new(self, Some(len)))
    }

    fn deserialize_tuple_struct<V>(
        self,
        name: &'static str,
        len: usize,
        visitor: V,
    ) -> Result<V::Value, Self::Error>
    where
        V: Visitor<'de>,
    {
        Err(unexpected_as::<V::Value>(format!("{name}:{len}")))
    }

    fn deserialize_map<V>(self, visitor: V) -> Result<V::Value, Self::Error>
    where
        V: Visitor<'de>,
    {
        Err(unexpected::<V::Value>())
    }

    fn deserialize_struct<V>(
        self,
        name: &'static str,
        fields: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, Self::Error>
    where
        V: Visitor<'de>,
    {
        debug!(r#struct = name, ?fields);
        self.containers
            .push_front(Container::Struct { name, fields });

        let outcome = match (self.meta.message, self.structure(name)) {
            (None, _) => visitor.visit_seq(Struct::new(self, name, fields)),

            (Some(_), Some(structure)) => {
                self.meta.field = Some(structure);
                let outcome = self.nested(structure.fields.into(), name, fields, visitor);
                self.meta.field = None;
                outcome
            }

            (Some(message), None) if name.ends_with("Request") || name.ends_with("Response") => {
                self.nested(message.fields.into(), name, fields, visitor)
            }

            (Some(_), None) => {
                if !is_envelope(name) {
                    warn!("deserialize_struct, no field meta for struct, name: {name}");
                }
                self.meta.field = None;
                self.nested(FieldLookup::default(), name, fields, visitor)
            }
        };

        _ = self.containers.pop_front();
        outcome
    }

    fn deserialize_enum<V>(
        self,
        name: &'static str,
        variants: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, Self::Error>
    where
        V: Visitor<'de>,
    {
        self.containers
            .push_front(Container::Enum { name, variants });
        let outcome = visitor.visit_enum(Enum::new(self, name));
        _ = self.containers.pop_front();
        outcome
    }

    fn deserialize_identifier<V>(self, visitor: V) -> Result<V::Value, Self::Error>
    where
        V: Visitor<'de>,
    {
        let enumeration = match self.containers.front() {
            Some(&Container::Enum { name, .. }) => Some(name),
            _ => None,
        };

        let variant = match (enumeration, self.kind, self.meta.message) {
            (Some("HeaderMezzanine"), Some(Kind::Request), _) => "Request",
            (Some("HeaderMezzanine"), Some(Kind::Response), _) => "Response",
            (Some("Body"), _, Some(message)) => message.name,
            (_, _, None) => return Err(Error::UnknownContainer),
            (_, _, Some(message)) => {
                let container = (self.containers.front(), Some(message));
                return Err(unexpected_as::<V::Value>(format!("{container:?}")));
            }
        };

        debug!(variant);
        visitor.visit_str(variant)
    }

    fn deserialize_ignored_any<V>(self, visitor: V) -> Result<V::Value, Self::Error>
    where
        V: Visitor<'de>,
    {
        Err(unexpected::<V::Value>())
    }
}

/// The batch header up to and including its length: the base offset, an
/// `i64`, then the batch length, an `i32` that counts what follows it.
const BATCH_LENGTH_END: usize = size_of::<i64>() + size_of::<i32>();

struct Batch {
    encoded: Bytes,
}

impl Batch {
    fn new(encoded: Bytes) -> Self {
        Self { encoded }
    }
}

impl<'de> SeqAccess<'de> for Batch {
    type Error = Error;

    fn next_element_seed<T>(&mut self, seed: T) -> Result<Option<T::Value>, Self::Error>
    where
        T: DeserializeSeed<'de>,
    {
        if !self.encoded.has_remaining() {
            return Ok(None);
        }

        let mut header = self.encoded.clone();
        let base_offset = header.try_get_i64()?;
        let batch_length = header.try_get_i32()?;
        debug!(base_offset, batch_length);

        let length = usize::try_from(batch_length)
            .ok()
            .filter(|&length| length <= header.remaining())
            .ok_or(Error::Overflow)?;

        let batch = self.encoded.split_to(BATCH_LENGTH_END + length);
        seed.deserialize(BatchDecoder::new(batch)).map(Some)
    }
}

pub struct BatchDecoder {
    encoded: Bytes,
}

impl BatchDecoder {
    pub fn new(encoded: Bytes) -> Self {
        Self { encoded }
    }
}

impl<'de> Deserializer<'de> for BatchDecoder {
    type Error = Error;

    fn deserialize_any<V>(self, visitor: V) -> std::result::Result<V::Value, Self::Error>
    where
        V: Visitor<'de>,
    {
        Err(unexpected::<V::Value>())
    }

    fn deserialize_bool<V>(self, visitor: V) -> std::result::Result<V::Value, Self::Error>
    where
        V: Visitor<'de>,
    {
        Err(unexpected::<V::Value>())
    }

    fn deserialize_i8<V>(self, visitor: V) -> std::result::Result<V::Value, Self::Error>
    where
        V: Visitor<'de>,
    {
        Err(unexpected::<V::Value>())
    }

    fn deserialize_i16<V>(self, visitor: V) -> std::result::Result<V::Value, Self::Error>
    where
        V: Visitor<'de>,
    {
        Err(unexpected::<V::Value>())
    }

    fn deserialize_i32<V>(self, visitor: V) -> std::result::Result<V::Value, Self::Error>
    where
        V: Visitor<'de>,
    {
        Err(unexpected::<V::Value>())
    }

    fn deserialize_i64<V>(self, visitor: V) -> std::result::Result<V::Value, Self::Error>
    where
        V: Visitor<'de>,
    {
        Err(unexpected::<V::Value>())
    }

    fn deserialize_u8<V>(self, visitor: V) -> std::result::Result<V::Value, Self::Error>
    where
        V: Visitor<'de>,
    {
        Err(unexpected::<V::Value>())
    }

    fn deserialize_u16<V>(self, visitor: V) -> std::result::Result<V::Value, Self::Error>
    where
        V: Visitor<'de>,
    {
        Err(unexpected::<V::Value>())
    }

    fn deserialize_u32<V>(self, visitor: V) -> std::result::Result<V::Value, Self::Error>
    where
        V: Visitor<'de>,
    {
        Err(unexpected::<V::Value>())
    }

    fn deserialize_u64<V>(self, visitor: V) -> std::result::Result<V::Value, Self::Error>
    where
        V: Visitor<'de>,
    {
        Err(unexpected::<V::Value>())
    }

    fn deserialize_f32<V>(self, visitor: V) -> std::result::Result<V::Value, Self::Error>
    where
        V: Visitor<'de>,
    {
        Err(unexpected::<V::Value>())
    }

    fn deserialize_f64<V>(self, visitor: V) -> std::result::Result<V::Value, Self::Error>
    where
        V: Visitor<'de>,
    {
        Err(unexpected::<V::Value>())
    }

    fn deserialize_char<V>(self, visitor: V) -> std::result::Result<V::Value, Self::Error>
    where
        V: Visitor<'de>,
    {
        Err(unexpected::<V::Value>())
    }

    fn deserialize_str<V>(self, visitor: V) -> std::result::Result<V::Value, Self::Error>
    where
        V: Visitor<'de>,
    {
        Err(unexpected::<V::Value>())
    }

    fn deserialize_string<V>(self, visitor: V) -> std::result::Result<V::Value, Self::Error>
    where
        V: Visitor<'de>,
    {
        Err(unexpected::<V::Value>())
    }

    fn deserialize_bytes<V>(self, visitor: V) -> std::result::Result<V::Value, Self::Error>
    where
        V: Visitor<'de>,
    {
        let Self { encoded } = self;
        visitor.visit_bytes(&encoded)
    }

    fn deserialize_byte_buf<V>(self, visitor: V) -> std::result::Result<V::Value, Self::Error>
    where
        V: Visitor<'de>,
    {
        let Self { encoded } = self;
        visitor.visit_byte_buf(encoded.into())
    }

    fn deserialize_option<V>(self, visitor: V) -> std::result::Result<V::Value, Self::Error>
    where
        V: Visitor<'de>,
    {
        Err(unexpected::<V::Value>())
    }

    fn deserialize_unit<V>(self, visitor: V) -> std::result::Result<V::Value, Self::Error>
    where
        V: Visitor<'de>,
    {
        Err(unexpected::<V::Value>())
    }

    fn deserialize_unit_struct<V>(
        self,
        name: &'static str,
        visitor: V,
    ) -> std::result::Result<V::Value, Self::Error>
    where
        V: Visitor<'de>,
    {
        Err(unexpected_as::<V::Value>(name))
    }

    fn deserialize_newtype_struct<V>(
        self,
        name: &'static str,
        visitor: V,
    ) -> std::result::Result<V::Value, Self::Error>
    where
        V: Visitor<'de>,
    {
        Err(unexpected_as::<V::Value>(name))
    }

    fn deserialize_seq<V>(self, visitor: V) -> std::result::Result<V::Value, Self::Error>
    where
        V: Visitor<'de>,
    {
        Err(unexpected::<V::Value>())
    }

    fn deserialize_tuple<V>(
        self,
        len: usize,
        visitor: V,
    ) -> std::result::Result<V::Value, Self::Error>
    where
        V: Visitor<'de>,
    {
        Err(unexpected_as::<V::Value>(len))
    }

    fn deserialize_tuple_struct<V>(
        self,
        name: &'static str,
        len: usize,
        visitor: V,
    ) -> std::result::Result<V::Value, Self::Error>
    where
        V: Visitor<'de>,
    {
        Err(unexpected_as::<V::Value>(format!("{name}:{len}")))
    }

    fn deserialize_map<V>(self, visitor: V) -> std::result::Result<V::Value, Self::Error>
    where
        V: Visitor<'de>,
    {
        Err(unexpected::<V::Value>())
    }

    fn deserialize_struct<V>(
        self,
        name: &'static str,
        fields: &'static [&'static str],
        visitor: V,
    ) -> std::result::Result<V::Value, Self::Error>
    where
        V: Visitor<'de>,
    {
        Err(unexpected_as::<V::Value>(format!("{name}:{fields:?}")))
    }

    fn deserialize_enum<V>(
        self,
        name: &'static str,
        variants: &'static [&'static str],
        visitor: V,
    ) -> std::result::Result<V::Value, Self::Error>
    where
        V: Visitor<'de>,
    {
        Err(unexpected_as::<V::Value>(format!("{name}:{variants:?}")))
    }

    fn deserialize_identifier<V>(self, visitor: V) -> std::result::Result<V::Value, Self::Error>
    where
        V: Visitor<'de>,
    {
        Err(unexpected::<V::Value>())
    }

    fn deserialize_ignored_any<V>(self, visitor: V) -> std::result::Result<V::Value, Self::Error>
    where
        V: Visitor<'de>,
    {
        Err(unexpected::<V::Value>())
    }
}

#[derive(Debug)]
struct Seq<'de, 'a> {
    de: &'a mut Decoder<'de>,
    length: Option<usize>,
}

impl<'de, 'a> Seq<'de, 'a> {
    fn new(de: &'a mut Decoder<'de>, length: Option<usize>) -> Self {
        Self { de, length }
    }
}

impl<'de> SeqAccess<'de> for Seq<'de, '_> {
    type Error = Error;

    fn next_element_seed<T>(&mut self, seed: T) -> Result<Option<T::Value>, Self::Error>
    where
        T: DeserializeSeed<'de>,
    {
        if let Some(remaining) = self.length.as_mut() {
            let Some(left) = remaining.checked_sub(1) else {
                return Ok(None);
            };
            *remaining = left;
        }

        seed.deserialize(&mut *self.de).map(Some)
    }
}

#[derive(Debug)]
struct Struct<'de, 'a> {
    de: &'a mut Decoder<'de>,
    name: &'static str,
    fields: &'static [&'static str],
    index: usize,
}

impl<'de, 'a> Struct<'de, 'a> {
    fn new(de: &'a mut Decoder<'de>, name: &'static str, fields: &'static [&'static str]) -> Self {
        let index = 0;
        Self {
            de,
            name,
            fields,
            index,
        }
    }
}

impl<'de> SeqAccess<'de> for Struct<'de, '_> {
    type Error = Error;

    fn next_element_seed<T>(&mut self, seed: T) -> Result<Option<T::Value>, Self::Error>
    where
        T: DeserializeSeed<'de>,
    {
        let field = self.fields[self.index];
        self.index += 1;

        let de = &mut *self.de;
        de.field = Some(field);
        if let Some(lookup) = de.meta.parse.front() {
            de.meta.field = lookup.field(field);
        }

        debug!(
            r#struct = self.name,
            field,
            type_name = type_name::<T::Value>()
        );

        de.path.push_front(field);
        let outcome = seed.deserialize(&mut *de).map(Some);
        _ = de.path.pop_front();
        outcome
    }
}

#[derive(Debug)]
struct Enum<'de, 'a> {
    de: &'a mut Decoder<'de>,
    name: &'static str,
}

impl<'de, 'a> Enum<'de, 'a> {
    fn new(de: &'a mut Decoder<'de>, name: &'static str) -> Self {
        Self { de, name }
    }
}

impl<'de> EnumAccess<'de> for Enum<'de, '_> {
    type Error = Error;
    type Variant = Self;

    fn variant_seed<V>(self, seed: V) -> Result<(V::Value, Self::Variant), Self::Error>
    where
        V: DeserializeSeed<'de>,
    {
        seed.deserialize(&mut *self.de)
            .map(|variant| (variant, self))
    }
}

impl<'de> VariantAccess<'de> for Enum<'de, '_> {
    type Error = Error;

    fn unit_variant(self) -> Result<(), Self::Error> {
        Err(Error::Message("expecting string".into()))
    }

    fn newtype_variant_seed<T>(self, seed: T) -> Result<T::Value, Self::Error>
    where
        T: DeserializeSeed<'de>,
    {
        seed.deserialize(self.de)
    }

    fn tuple_variant<V>(self, len: usize, visitor: V) -> Result<V::Value, Self::Error>
    where
        V: Visitor<'de>,
    {
        Err(unexpected_as::<V::Value>(len))
    }

    fn struct_variant<V>(
        self,
        fields: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, Self::Error>
    where
        V: Visitor<'de>,
    {
        let Self { de, name } = self;
        de.deserialize_struct(name, fields, visitor)
    }
}

#[cfg(test)]
mod accepted_forms {
    //! What the two deserializers in this file accept, and what they refuse
    //! (#556).
    //!
    //! Nothing on the wire says what a value is. The frame's API key and
    //! version name a schema, and everything after that is position and width
    //! — so a form outside the set a decoder reads cannot be guessed at from
    //! the bytes. Refusing is the only answer that does not fabricate a value,
    //! which is the same argument #351 makes for the encoder.

    use super::*;
    use bytes::Bytes;
    use serde::{Deserialize, de::DeserializeOwned};
    use std::{collections::BTreeMap, fmt::Debug, io::Cursor};

    /// Reads a value with no message metadata in play, which is the decoder as
    /// [`Decoder::new`] hands it out: no API key, no version, so every field is
    /// valid, nothing is nullable and nothing is flexible.
    fn decoded<T>(encoded: &[u8]) -> Result<T>
    where
        T: DeserializeOwned,
    {
        let mut reader = Cursor::new(encoded);
        let mut decoder = Decoder::new(&mut reader);
        T::deserialize(&mut decoder)
    }

    /// Reads a value out of a record batch's bytes.
    fn from_batch<T>(encoded: &[u8]) -> Result<T>
    where
        T: DeserializeOwned,
    {
        T::deserialize(BatchDecoder::new(Bytes::copy_from_slice(encoded)))
    }

    fn assert_unexpected_type(error: Error) {
        assert!(
            matches!(error, Error::UnexpectedType(_)),
            "expected UnexpectedType, got {error:?}"
        );
    }

    /// A visitor that answers nothing, for the arms that refuse before they
    /// reach one.
    struct Nothing;

    impl<'de> Visitor<'de> for Nothing {
        type Value = ();

        fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
            formatter.write_str("nothing")
        }
    }

    /// A value asked for by a method a generated type never asks for.
    ///
    /// Each of these exists because `serde`'s own impls route elsewhere: `&str`
    /// refuses a transient string, `Bytes` asks for a `byte_buf`, and there is
    /// no `Deserialize` at all that calls `deserialize_identifier` outside a
    /// derived enum.
    macro_rules! asks_for {
        ($name:ident, $method:ident) => {
            #[derive(Debug)]
            struct $name;

            impl<'de> Deserialize<'de> for $name {
                fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
                where
                    D: Deserializer<'de>,
                {
                    deserializer.$method(Nothing).map(|()| Self)
                }
            }
        };
    }

    asks_for!(Any, deserialize_any);
    asks_for!(Identifier, deserialize_identifier);
    asks_for!(IgnoredAny, deserialize_ignored_any);

    /// A visitor that accepts a byte array, for the two arms that hand one
    /// over.
    struct Octets;

    impl<'de> Visitor<'de> for Octets {
        type Value = Vec<u8>;

        fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
            formatter.write_str("a byte array")
        }

        fn visit_bytes<E>(self, v: &[u8]) -> Result<Self::Value, E>
        where
            E: serde::de::Error,
        {
            Ok(v.to_vec())
        }

        fn visit_byte_buf<E>(self, v: Vec<u8>) -> Result<Self::Value, E>
        where
            E: serde::de::Error,
        {
            Ok(v)
        }
    }

    /// A byte array asked for by the borrowed arm, which `Bytes` does not use:
    /// it needs an owned value, so it asks for a `byte_buf`.
    #[derive(Debug)]
    struct AsBytes(Vec<u8>);

    impl<'de> Deserialize<'de> for AsBytes {
        fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
        where
            D: Deserializer<'de>,
        {
            deserializer.deserialize_bytes(Octets).map(AsBytes)
        }
    }

    /// A byte array asked for by the owned arm.
    #[derive(Debug)]
    struct AsByteBuf(Vec<u8>);

    impl<'de> Deserialize<'de> for AsByteBuf {
        fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
        where
            D: Deserializer<'de>,
        {
            deserializer.deserialize_byte_buf(Octets).map(AsByteBuf)
        }
    }

    /// A string asked for by the borrowed arm.
    #[derive(Debug)]
    struct Str(String);

    impl<'de> Deserialize<'de> for Str {
        fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
        where
            D: Deserializer<'de>,
        {
            struct V;

            impl<'de> Visitor<'de> for V {
                type Value = String;

                fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                    formatter.write_str("a string")
                }

                fn visit_str<E>(self, v: &str) -> Result<Self::Value, E>
                where
                    E: serde::de::Error,
                {
                    Ok(v.to_owned())
                }
            }

            deserializer.deserialize_str(V).map(Str)
        }
    }

    /// Every fixed-width number is big-endian.
    ///
    /// The unsigned widths and the floats are answered for even though the
    /// generated types do not use them: Kafka's schema has `int8` through
    /// `int64`, `uint16`, `uint32` and `float64`, and no `uint64` or `float32`
    /// at all.
    #[test]
    fn every_fixed_width_number_is_big_endian() -> Result<()> {
        assert!(decoded::<bool>(&[1])?);
        assert!(!decoded::<bool>(&[0])?);
        assert_eq!(-1i8, decoded::<i8>(&[255])?);
        assert_eq!(-2i16, decoded::<i16>(&[255, 254])?);
        assert_eq!(-3i32, decoded::<i32>(&[255, 255, 255, 253])?);
        assert_eq!(
            -4i64,
            decoded::<i64>(&[255, 255, 255, 255, 255, 255, 255, 252])?
        );
        assert_eq!(7u8, decoded::<u8>(&[7])?);
        assert_eq!(8u16, decoded::<u16>(&[0, 8])?);
        assert_eq!(9u32, decoded::<u32>(&[0, 0, 0, 9])?);
        assert_eq!(10u64, decoded::<u64>(&[0, 0, 0, 0, 0, 0, 0, 10])?);
        assert_eq!(1.5f32, decoded::<f32>(&1.5f32.to_be_bytes())?);
        assert_eq!(2.5f64, decoded::<f64>(&2.5f64.to_be_bytes())?);

        Ok(())
    }

    /// Without a version, a string and a byte array carry a four-byte length:
    /// the non-flexible encoding, which is what a decoder with no message
    /// metadata falls back to.
    #[test]
    fn a_string_and_a_byte_array_carry_a_four_byte_length() -> Result<()> {
        assert_eq!("abc", decoded::<String>(&[0, 0, 0, 3, b'a', b'b', b'c'])?);
        assert_eq!("abc", decoded::<Str>(&[0, 0, 0, 3, b'a', b'b', b'c'])?.0);
        assert_eq!(
            Bytes::from_static(&[1, 2]),
            decoded::<Bytes>(&[0, 0, 0, 2, 1, 2])?
        );
        assert_eq!(vec![1, 2], decoded::<AsBytes>(&[0, 0, 0, 2, 1, 2])?.0);
        assert_eq!(vec![1, 2], decoded::<AsByteBuf>(&[0, 0, 0, 2, 1, 2])?.0);

        Ok(())
    }

    /// A newtype struct is its inner value, with nothing around it.
    ///
    /// Which is what makes the generated wrappers — `Uuid`, the varint types,
    /// the mezzanine newtypes — free on the wire.
    #[test]
    fn a_newtype_struct_is_its_inner_value() -> Result<()> {
        #[derive(Debug, Deserialize, PartialEq)]
        struct Wrapper(i32);

        assert_eq!(Wrapper(7), decoded::<Wrapper>(&[0, 0, 0, 7])?);

        Ok(())
    }

    /// A length past the maximum message size is refused before it is
    /// allocated.
    ///
    /// The length is four bytes the peer chose, so a twelve-byte frame can ask
    /// for four gigabytes. The guard is what stops `vec![0u8; length]` running
    /// first and the read failing afterwards — which is a `Vec` allocation, not
    /// a read, and so not something the frame size bounds. All three string and
    /// bytes arms carry it: until #556 the borrowed one did not.
    #[test]
    fn a_length_past_the_maximum_message_size_is_refused_before_it_is_allocated() {
        let hostile = [0x40, 0x00, 0x00, 0x01];

        for error in [
            decoded::<String>(&hostile).expect_err("a gigabyte string"),
            decoded::<Str>(&hostile).expect_err("a gigabyte string"),
            decoded::<AsByteBuf>(&hostile).expect_err("a gigabyte byte array"),
        ] {
            assert!(
                matches!(error, Error::MessageMaxSizeExceeded(length)
                    if length == MESSAGE_MAX_SIZE + 1),
                "expected MessageMaxSizeExceeded, got {error:?}"
            );
        }
    }

    /// The protocol decoder refuses the forms the wire format cannot carry.
    ///
    /// `deserialize_any` is the one worth naming: a self-describing format
    /// answers it, and this one cannot, so a `Deserialize` written against
    /// `serde_json`'s data model fails here rather than reading the next bytes
    /// as whatever it hoped for.
    #[test]
    fn the_protocol_decoder_refuses_what_the_wire_format_cannot_carry() {
        let payload = [0, 0, 0, 1, 0, 0, 0, 0];

        for error in [
            decoded::<Any>(&payload).expect_err("a self-describing value"),
            decoded::<char>(&payload).expect_err("a char"),
            decoded::<()>(&payload).expect_err("a unit"),
            decoded::<BTreeMap<i32, i32>>(&payload).expect_err("a map"),
            decoded::<IgnoredAny>(&payload).expect_err("an ignored value"),
        ] {
            assert_unexpected_type(error);
        }
    }

    /// A unit struct and a tuple struct of two fields are refused.
    ///
    /// Apart because a one-field tuple struct is a newtype struct, which the
    /// decoder does support, and because both of these carry their name into
    /// the error.
    #[test]
    fn a_unit_struct_and_a_tuple_struct_are_refused() {
        #[allow(dead_code)]
        #[derive(Debug, Deserialize)]
        struct UnitStruct;

        #[allow(dead_code)]
        #[derive(Debug, Deserialize)]
        struct TupleStruct(i32, i32);

        for error in [
            decoded::<UnitStruct>(&[]).expect_err("a unit struct"),
            decoded::<TupleStruct>(&[0, 0, 0, 1, 0, 0, 0, 2]).expect_err("a tuple struct"),
        ] {
            assert_unexpected_type(error);
        }
    }

    /// Asked which variant to read with no message metadata to answer from, the
    /// decoder says so.
    ///
    /// [`Body`](crate::Body) and [`Header`](crate::Header) are enums, and which
    /// variant to read comes from the API key — so a decoder that was handed
    /// neither an API key nor a container it recognises has nothing to answer
    /// with. `UnknownContainer` rather than a guess is what makes
    /// `Frame::response_from_bytes` require the caller to supply the key.
    #[test]
    fn an_enum_with_no_message_metadata_is_an_unknown_container() {
        let error = decoded::<Identifier>(&[]).expect_err("no container");

        assert!(
            matches!(error, Error::UnknownContainer),
            "expected UnknownContainer, got {error:?}"
        );
    }

    /// A record batch is read as bytes, and nothing else.
    ///
    /// [`BatchDecoder`] hands the whole of one batch to whoever asked for it,
    /// which is `deflated::Batch`'s own `Decode` — it parses the fixed
    /// forty-nine byte header itself, because the batch layout is not
    /// version-negotiated and does not go through the message metadata.
    #[test]
    fn a_record_batch_is_read_as_bytes_and_nothing_else() -> Result<()> {
        assert_eq!(
            Bytes::from_static(&[1, 2, 3]),
            from_batch::<Bytes>(&[1, 2, 3])?
        );
        assert_eq!(b"abc".to_vec(), from_batch::<AsBytes>(b"abc")?.0);

        let payload = [0u8, 0, 0, 1, 0, 0, 0, 0];

        for error in [
            from_batch::<Any>(&payload).expect_err("a self-describing value"),
            from_batch::<bool>(&payload).expect_err("a bool"),
            from_batch::<i8>(&payload).expect_err("an i8"),
            from_batch::<i16>(&payload).expect_err("an i16"),
            from_batch::<i32>(&payload).expect_err("an i32"),
            from_batch::<i64>(&payload).expect_err("an i64"),
            from_batch::<u8>(&payload).expect_err("a u8"),
            from_batch::<u16>(&payload).expect_err("a u16"),
            from_batch::<u32>(&payload).expect_err("a u32"),
            from_batch::<u64>(&payload).expect_err("a u64"),
            from_batch::<f32>(&payload).expect_err("an f32"),
            from_batch::<f64>(&payload).expect_err("an f64"),
            from_batch::<char>(&payload).expect_err("a char"),
            from_batch::<String>(&payload).expect_err("a string"),
            from_batch::<Str>(&payload).expect_err("a borrowed string"),
            from_batch::<Option<i32>>(&payload).expect_err("an option"),
            from_batch::<()>(&payload).expect_err("a unit"),
            from_batch::<Vec<i32>>(&payload).expect_err("a sequence"),
            from_batch::<(i32, i32)>(&payload).expect_err("a tuple"),
            from_batch::<BTreeMap<i32, i32>>(&payload).expect_err("a map"),
            from_batch::<Identifier>(&payload).expect_err("an identifier"),
            from_batch::<IgnoredAny>(&payload).expect_err("an ignored value"),
        ] {
            assert_unexpected_type(error);
        }

        Ok(())
    }

    /// A struct, a unit struct, a tuple struct, a newtype struct and an enum
    /// are refused by the record-batch decoder too.
    ///
    /// Named separately because each carries its own name into the error, so
    /// they cannot share the loop above.
    #[test]
    fn a_record_batch_refuses_every_named_form() {
        #[allow(dead_code)]
        #[derive(Debug, Deserialize)]
        struct UnitStruct;

        #[allow(dead_code)]
        #[derive(Debug, Deserialize)]
        struct TupleStruct(i32, i32);

        #[allow(dead_code)]
        #[derive(Debug, Deserialize)]
        struct Newtype(i32);

        #[allow(dead_code)]
        #[derive(Debug, Deserialize)]
        struct Pair {
            first: i32,
        }

        #[allow(dead_code)]
        #[derive(Debug, Deserialize)]
        enum Variants {
            Unit,
        }

        let payload = [0u8, 0, 0, 1];

        for error in [
            from_batch::<UnitStruct>(&payload).expect_err("a unit struct"),
            from_batch::<TupleStruct>(&payload).expect_err("a tuple struct"),
            from_batch::<Newtype>(&payload).expect_err("a newtype struct"),
            from_batch::<Pair>(&payload).expect_err("a struct"),
            from_batch::<Variants>(&payload).expect_err("an enum"),
        ] {
            assert_unexpected_type(error);
        }
    }

    /// A batch whose declared length runs past the records it was read from is
    /// refused.
    ///
    /// The records field is a length and then that many bytes of batches, each
    /// of which declares its own length again. The two can disagree — the outer
    /// length is what the frame supplied and the inner one is what the batch
    /// header claims — and splitting on the claim is what would panic.
    #[test]
    fn a_batch_declaring_more_bytes_than_it_has_is_refused() {
        let mut batch = Batch::new(Bytes::from_static(&[0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 3, 231]));

        let error = batch
            .next_element::<Bytes>()
            .expect_err("a batch claiming 999 bytes of nothing");

        assert!(
            matches!(error, Error::Overflow),
            "expected Overflow, got {error:?}"
        );
    }

    /// A batch declaring a negative length is refused.
    ///
    /// The length was cast to `usize` and handed to `BytesMut::with_capacity`
    /// before it was compared with what was left, so `-1` asked for an
    /// allocation of `usize::MAX` bytes and a produce request carrying it
    /// panicked the decoder, in a release build too (DEV-809).
    #[test]
    fn a_batch_declaring_a_negative_length_is_refused() {
        let mut batch = Batch::new(Bytes::from_static(&[
            0, 0, 0, 0, 0, 0, 0, 0, 0xff, 0xff, 0xff, 0xff, 1, 2, 3,
        ]));

        let error = batch
            .next_element::<Bytes>()
            .expect_err("a batch claiming -1 bytes");

        assert!(
            matches!(error, Error::Overflow),
            "expected Overflow, got {error:?}"
        );
    }

    /// A batch is handed over whole: its base offset, its length, and the
    /// bytes the length counts, and nothing past them.
    #[test]
    fn a_batch_is_handed_over_whole() -> Result<()> {
        let mut batch = Batch::new(Bytes::from_static(&[
            0, 0, 0, 0, 0, 0, 0, 9, 0, 0, 0, 2, 7, 8, 0, 0, 0, 0, 0, 0, 0, 10, 0, 0, 0, 0,
        ]));

        assert_eq!(
            Some(Bytes::from_static(&[
                0, 0, 0, 0, 0, 0, 0, 9, 0, 0, 0, 2, 7, 8
            ])),
            batch.next_element::<Bytes>()?
        );
        assert_eq!(
            Some(Bytes::from_static(&[0, 0, 0, 0, 0, 0, 0, 10, 0, 0, 0, 0])),
            batch.next_element::<Bytes>()?
        );
        assert_eq!(None, batch.next_element::<Bytes>()?);

        Ok(())
    }

    /// A records field with nothing left in it is the end of the sequence.
    #[test]
    fn a_records_field_with_no_batches_left_ends_the_sequence() -> Result<()> {
        assert_eq!(None, Batch::new(Bytes::new()).next_element::<Bytes>()?);

        Ok(())
    }
}
