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

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fmt::{self, Display};
use std::io::{self, BufRead as _, BufReader};
use std::path::Path;
use std::{env, error, fs};

use convert_case::{Case, Casing as _};
use kodansu_model::wv::Wv;
use kodansu_model::{CommonStruct, Field, Listener, Message, MessageKind};
use proc_macro2::TokenStream;
use quote::{ToTokens, format_ident, quote};
use serde_json::Value;
use syn::{Expr, Type};

#[derive(Debug)]
#[allow(dead_code)]
enum Error {
    ExpectingArrayExpr(Box<Expr>),
    ExpectingPathExpr(Box<Expr>),
    ExpectingPathIdentExpr(Box<Expr>),
    ExpectingTupleExpr(Box<Expr>),
    Glob(glob::GlobError),
    Io(io::Error),
    Json(serde_json::Error),
    KafkaModel(kodansu_model::Error),
    Pattern(glob::PatternError),
    Syn(syn::Error),
}

impl Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_fmt(format_args!("{self:?}"))
    }
}

impl From<glob::GlobError> for Error {
    fn from(value: glob::GlobError) -> Self {
        Self::Glob(value)
    }
}

impl From<glob::PatternError> for Error {
    fn from(value: glob::PatternError) -> Self {
        Self::Pattern(value)
    }
}

impl From<syn::Error> for Error {
    fn from(value: syn::Error) -> Self {
        Self::Syn(value)
    }
}

impl From<io::Error> for Error {
    fn from(value: io::Error) -> Self {
        Self::Io(value)
    }
}

impl From<serde_json::Error> for Error {
    fn from(value: serde_json::Error) -> Self {
        Self::Json(value)
    }
}

impl From<kodansu_model::Error> for Error {
    fn from(value: kodansu_model::Error) -> Self {
        Self::KafkaModel(value)
    }
}

impl error::Error for Error {}

type Result<T, E = Error> = std::result::Result<T, E>;

fn read_value<P>(filename: P) -> Result<Value>
where
    P: AsRef<Path>,
{
    let descriptor = fs::File::open(filename)?;
    let mut stripped = Vec::new();
    for line in BufReader::new(descriptor).lines() {
        let Ok(line) = line else {
            continue;
        };
        let code = line
            .find("//")
            .map_or(line.as_str(), |comment| &line[..comment]);
        stripped.extend_from_slice(code.as_bytes());
    }
    // A malformed descriptor surfaces as `Error::Io`, as it did when the
    // parse ran inside the reader's chain, so a broken build reads the same
    // (Popsink/data-plane#5880).
    let parsed = serde_json::from_slice(&stripped).map_err(io::Error::from)?;
    Ok(parsed)
}

/// The module a message or structure named `name` is generated into: its name
/// in snake case.
fn module_of(name: &Type) -> syn::Path {
    let snake = spelled(name).to_case(Case::Snake);
    syn::parse_str::<syn::Path>(&snake).unwrap_or_else(|_| panic!("module: {}", spelled(name)))
}

/// `name` in `module`, as a path from the crate root: `crate::{module}`, with
/// `::{name}` after it when there is one.
fn path_in(prefix: &str, module: &syn::Path, name: Option<&Type>) -> syn::Path {
    let mut written = format!("{prefix}{}", spelled(module));
    if let Some(name) = name {
        written = format!("{written}::{}", spelled(name));
    }
    syn::parse_str::<syn::Path>(&written).unwrap_or_else(|_| panic!("path: {written}"))
}

/// How `tokens` reads as source.
fn spelled<T: ToTokens>(tokens: &T) -> String {
    tokens.to_token_stream().to_string()
}

/// With the `diagnostics` feature, the field the generator is typing, on the
/// build's stderr.
fn diagnose(module: &syn::Path, field: &Field, dependencies: &[Type]) {
    if cfg!(feature = "diagnostics") {
        let depends: Vec<String> = dependencies.iter().map(spelled).collect();
        eprintln!(
            "module: {}, field: {}, dependencies: {depends:?}, primitive: {}, nullable: {:?}",
            spelled(module),
            field.name(),
            field.kind().is_primitive(),
            field.nullable(),
        );
    }
}

fn kind(
    parent: Option<&Field>,
    module: &syn::Path,
    f: &Field,
    dependencies: &[Type],
) -> TokenStream {
    diagnose(module, f, dependencies);

    let kind = f.kind();
    let named = kind.type_name();
    let element = if kind.is_sequence() {
        quote!(Vec<#named>)
    } else {
        named.into_token_stream()
    };

    let always_present = f.tag().is_none()
        && f.nullable().is_none()
        && !kind.is_sequence()
        && f.versions().is_mandatory(parent.map(Field::versions));
    if always_present {
        element
    } else {
        quote!(Option<#element>)
    }
}

fn tag_kind(
    _parent: Option<&Field>,
    module: &syn::Path,
    f: &Field,
    _dependencies: &[Type],
) -> TokenStream {
    diagnose(module, f, &[]);

    let named = f.kind().type_name();
    if f.kind().is_sequence() {
        quote!(Vec<#module::#named>)
    } else if f.kind().is_primitive() {
        named.into_token_stream()
    } else {
        quote!(#module::#named)
    }
}

fn body_enum(messages: &[Message], include_tag: bool) -> TokenStream {
    let names: Vec<Type> = messages.iter().map(Message::type_name).collect();
    let modules: Vec<syn::Path> = names.iter().map(module_of).collect();

    let derive = quote!(#[derive(Clone, Debug, PartialEq, PartialOrd, serde::Deserialize, serde::Serialize)]);
    let (declared, source, target) = if include_tag {
        let declared = quote! {
            #[non_exhaustive]
            #derive
            #[serde(from = "mezzanine::Body")]
            #[serde(into = "mezzanine::Body")]
            #[doc = "A Kafka API request or response message body."]
            pub enum Body
        };
        (declared, quote!(mezzanine::Body), quote!(crate::))
    } else {
        let declared = quote!(#derive pub(crate) enum Body);
        (declared, quote!(crate::Body), TokenStream::new())
    };
    let throttle = include_tag.then(|| throttle_time_ms(messages));

    // One match arm per API key per version, ~800 lines of it. The
    // length is the protocol's, not anyone's to shorten, so the
    // generator states the allow rather than #555 moving its gate.
    quote! {
        #declared {
            #(#names(#modules::#names)),*
        }

        #throttle

        impl From<#source> for Body {
            #[allow(clippy::too_many_lines)]
            fn from(value: #source) -> Self {
                match value {
                    #(#source::#names(inner) => {
                        Body::#names(#target #modules::#names::from(inner))
                    }),*
                }
            }
        }
    }
}

/// `Body::with_throttle_time_ms`: answer a throttle without knowing which
/// response is being answered (#384).
///
/// `throttle_time_ms` is on nearly every response and was a hardcoded zero at
/// forty-eight call sites. A quota is decided in one layer, above the service
/// that builds the body and below the codec, and that layer holds a [`Body`]
/// rather than a `ProduceResponse` — so without this it would need a
/// hand-written match over ninety variants, which is exactly the kind of list
/// that is complete on the day it is written and silently short afterwards.
/// The generator already knows which messages carry the field.
///
/// A body without the field is returned unchanged rather than refused: the
/// throttle is advisory on the wire, and a client that cannot be told still has
/// its connection muted, which is what actually enforces the limit.
fn throttle_time_ms(messages: &[Message]) -> TokenStream {
    let mut arms = Vec::new();
    for message in messages
        .iter()
        .filter(|message| message.kind() == MessageKind::Response)
    {
        let carried = message
            .fields()
            .iter()
            .find(|field| field.name() == "ThrottleTimeMs");
        let Some(field) = carried else {
            continue;
        };
        let name = message.type_name();
        let ident = field.ident();

        // The same test `kind` applies to decide the generated type: a field
        // absent from the earliest versions of a response is `Option<i32>`,
        // one present in all of them is a bare `i32`.
        let bare = field.nullable().is_none() && field.versions().is_mandatory(None);
        let value = if bare {
            quote! { throttle_time_ms }
        } else {
            quote! { Some(throttle_time_ms) }
        };
        arms.push(quote! {
            Body::#name(mut inner) => {
                inner.#ident = #value;
                Body::#name(inner)
            }
        });
    }

    quote! {
        impl Body {
            #[doc = "Answer this response with a throttle, when it is a response that can carry one."]
            #[must_use]
            pub fn with_throttle_time_ms(self, throttle_time_ms: i32) -> Self {
                match self {
                    #(#arms)*
                    otherwise => otherwise,
                }
            }
        }
    }
}

/// The fields a struct holds on one side: every one on the tagged side; on the
/// mezzanine only the untagged ones, its tagged ones riding in the tag buffer.
fn held(fields: &[Field], include_tag: bool) -> impl Iterator<Item = &Field> {
    fields
        .iter()
        .filter(move |field| include_tag || field.tag().is_none())
}

/// `[` and `]` in a descriptor's `about` are escaped, or rustdoc would take
/// them for intra-doc links and `broken_intra_doc_links` would refuse them.
fn visibility_field_kind(
    parent: Option<&Field>,
    visibility: Option<&TokenStream>,
    fields: &[Field],
    module: &syn::Path,
    dependencies: &[Type],
    include_tag: bool,
) -> Vec<TokenStream> {
    held(fields, include_tag)
        .map(|field| {
            let doc = field.about().map(|about| {
                let escaped = about.replace('[', "\\[").replace(']', "\\]");
                quote!(#[doc = #escaped])
            });
            let ident = field.ident();
            let typed = kind(parent, module, field, dependencies);
            quote!(#doc #visibility #ident: #typed)
        })
        .collect()
}

fn root_message_struct(message: &Message, include_tag: bool) -> TokenStream {
    let name = message.type_name();
    let module = module_of(&name);
    let structs = message_struct(
        &module,
        None,
        &name,
        message.fields(),
        message.common_structs(),
        include_tag,
    );
    if !include_tag {
        return quote!(pub mod #module { #structs });
    }

    let key = message.api_key();
    let api_name = message.name();
    quote! {
        pub mod #module {
            use super::*;

            #structs

            impl From<#name> for Body {
                fn from(value: #name) -> Body {
                    Body::#name(value)
                }
            }

            impl TryFrom<Body> for #name {
                type Error = Error;

                fn try_from(value: Body) -> Result<Self, Self::Error> {
                    if let Body::#name(inner) = value {
                        Ok(inner)
                    } else {
                        Err(Error::UnexpectedType(format!("{value:?}")))
                    }
                }
            }

            impl ApiKey for #name {
                const KEY: i16 = #key;
            }

            impl ApiName for #name {
                const NAME: &'static str = #api_name;
            }
        }

        pub use #module::#name;
    }
}

/// `#[derive(..)]` for a generated struct, with `Eq`, `Hash` and `Ord` unless
/// one of its fields holds a float, which has none of them.
fn derives(fields: &[Field]) -> TokenStream {
    let total = (!fields.iter().any(Field::has_float)).then(|| quote!(Eq, Hash, Ord,));
    quote! {
        #[derive(Clone, Debug, Default, #total PartialEq, PartialOrd, serde::Deserialize, serde::Serialize)]
    }
}

/// A generated struct's declaration: `#[non_exhaustive]` and public on the
/// tagged side; crate-private on the mezzanine, with the tag buffer after its
/// fields.
fn declaration(
    parent: Option<&Field>,
    module: &syn::Path,
    name: &Type,
    fields: &[Field],
    dependencies: &[Type],
    include_tag: bool,
) -> TokenStream {
    let public = quote!(pub);
    let declared = visibility_field_kind(
        parent,
        Some(&public),
        fields,
        module,
        dependencies,
        include_tag,
    );
    let derives = derives(fields);
    if include_tag {
        quote! {
            #[non_exhaustive]
            #derives
            pub struct #name {
                #(#declared,)*
            }
        }
    } else {
        quote! {
            #derives
            pub(crate) struct #name {
                #(#declared,)*
                pub tag_buffer: Option<crate::primitive::tagged::TagBuffer>,
            }
        }
    }
}

/// An untagged field carried from `value` on the other side: a primitive as it
/// is, a structure converted, element by element in a sequence and inside the
/// option of a nullable one.
fn carried(field: &Field) -> TokenStream {
    let f = field.ident();
    let kind = field.kind();
    if kind.is_primitive() || kind.is_sequence_of_primitive() {
        quote!(#f: value.#f)
    } else if kind.is_sequence() {
        quote!(#f: value.#f.map(|v| v.into_iter().map(Into::into).collect()))
    } else if field.nullable().is_some() {
        quote!(#f: value.#f.map(|#f| #f.into()))
    } else {
        quote!(#f: value.#f.into())
    }
}

/// The conversion of a decoded tagged field, bound to its own name, into the
/// other side's type.
fn converted(field: &Field) -> TokenStream {
    let f = field.ident();
    if field.kind().is_sequence() {
        quote!(#f.into_iter().map(Into::into).collect())
    } else {
        quote!(#f.into())
    }
}

/// A tagged field read out of the mezzanine's tag buffer into a local of its
/// own name: `None` when the buffer lacks it or it does not decode.
fn tag_read(module: &syn::Path, parent: Option<&Field>, field: &Field) -> TokenStream {
    let f = field.ident();
    let tag = field.tag();
    let decoded = tag_kind(parent, module, field, &[]);
    if field.kind().is_primitive() {
        return quote! {
            let #f = value.tag_buffer.as_ref().and_then(|tag_buffer|
                tag_buffer.decode::<#decoded>(&#tag).ok().unwrap_or(None));
        };
    }

    let into = converted(field);
    quote! {
        let #f = if let Some(tag_buffer) = value.tag_buffer.as_ref() {
            if let Ok(Some(#f)) = tag_buffer.decode::<#decoded>(&#tag) {
                Some(#into)
            } else {
                None
            }
        } else {
            None
        };
    }
}

/// A tagged field, when present, encoded onto the mezzanine's tag buffer. One
/// that fails to encode is left off, as one that is absent is.
fn tag_written(module: &syn::Path, parent: Option<&Field>, field: &Field) -> TokenStream {
    let f = field.ident();
    let tag = field.tag();
    let encode = quote!(crate::primitive::tagged::TagField::encode);
    if field.kind().is_primitive() {
        return quote! {
            if let Some(#f) = value.#f
                && let Ok(encoded) = #encode(#tag, &#f) {
                tag_buffer.push(encoded);
            }
        };
    }

    let encoded = tag_kind(parent, module, field, &[]);
    let into = converted(field);
    quote! {
        if let Some(#f) = value.#f {
            let mezzanine: #encoded = #into;

            if let Ok(encoded) = #encode(#tag, &mezzanine) {
                tag_buffer.push(encoded);
            }
        }
    }
}

/// `From` the other side's struct of the same name: the tagged side out of the
/// mezzanine, reading its tagged fields from the tag buffer; the mezzanine out
/// of the tagged side, writing them into one.
fn conversion(
    module: &syn::Path,
    parent: Option<&Field>,
    name: &Type,
    fields: &[Field],
    include_tag: bool,
) -> TokenStream {
    let mezzanine = path_in("crate::mezzanine::", module, None);
    let (tagged, untagged): (Vec<&Field>, Vec<&Field>) =
        fields.iter().partition(|field| field.tag().is_some());

    if include_tag {
        let source = path_in("crate::mezzanine::", module, Some(name));
        let reads = tagged
            .iter()
            .map(|field| tag_read(&mezzanine, parent, field));
        let assignments = fields.iter().map(|field| {
            if field.tag().is_some() {
                field.ident().into_token_stream()
            } else {
                carried(field)
            }
        });
        return quote! {
            impl From<#source> for #name {
                fn from(value: #source) -> Self {
                    #(#reads)*

                    Self {
                        #(#assignments,)*
                    }
                }
            }
        };
    }

    let source = path_in("crate::", module, Some(name));
    let capacity = tagged.len();
    let writes = tagged
        .iter()
        .map(|field| tag_written(&mezzanine, parent, field));
    let assignments = untagged.iter().map(|field| carried(field));
    quote! {
        impl From<#source> for #name {
            fn from(value: #source) -> Self {
                #[allow(unused_mut)]
                let mut tag_buffer = Vec::with_capacity(#capacity);

                #(#writes)*

                Self {
                    #(#assignments,)*
                    tag_buffer: Some(tag_buffer.into()),
                }
            }
        }
    }
}

/// A consuming setter per field, tagged ones included, on the tagged side.
fn builders(
    parent: Option<&Field>,
    module: &syn::Path,
    name: &Type,
    fields: &[Field],
    dependencies: &[Type],
) -> TokenStream {
    let setters = fields.iter().map(|field| {
        let ident = field.ident();
        let typed = kind(parent, module, field, dependencies);
        quote! {
            pub fn #ident(mut self, #ident: #typed) -> Self {
                self.#ident = #ident;
                self
            }
        }
    });
    quote! {
        impl #name {
            #(#setters)*
        }
    }
}

fn message_struct(
    module: &syn::Path,
    parent: Option<&Field>,
    name: &Type,
    fields: &[Field],
    common_structs: Option<&[CommonStruct]>,
    include_tag: bool,
) -> TokenStream {
    let common_structs = common_structs.unwrap_or_default();
    let nesting: Vec<(&Field, &[Field])> = fields
        .iter()
        .filter_map(|field| Some((field, field.fields()?)))
        .collect();
    let dependencies: Vec<Type> = nesting
        .iter()
        .map(|(field, _)| field.kind().type_name())
        .chain(common_structs.iter().map(CommonStruct::type_name))
        .collect();

    let nested = nesting.iter().map(|&(field, children)| {
        let named = field.kind().type_name();
        message_struct(module, Some(field), &named, children, None, include_tag)
    });
    let shared = common_structs.iter().map(|structure| {
        let named = structure.type_name();
        common_struct(parent, module, &named, structure.fields(), include_tag)
    });

    let declaration = declaration(parent, module, name, fields, &dependencies, include_tag);
    let conversion =
        (!fields.is_empty()).then(|| conversion(module, parent, name, fields, include_tag));
    if !include_tag {
        return quote! {
            #declaration
            #conversion
            #(#nested)*
            #(#shared)*
        };
    }

    let maximum_allocation_size = maximum_allocation_size(name, fields, include_tag);
    let builders = builders(parent, module, name, fields, &dependencies);
    quote! {
        #declaration
        #conversion
        #maximum_allocation_size
        #builders
        #(#nested)*
        #(#shared)*
    }
}

fn maximum_allocation_size(name: &Type, fields: &[Field], include_tag: bool) -> TokenStream {
    let sized = held(fields, include_tag).map(Field::ident);

    // Every struct ends with a tag buffer in a flexible version, and none of it
    // was counted — so the estimate under-counted by a byte per struct, which is
    // linear in the number of topic and partition structs in a `FetchResponse`
    // (#312). Charged unconditionally: this arithmetic has no `api_version` to
    // consult, and over-reserving is the safe direction for a *maximum*
    // allocation size.
    let tagged = fields.iter().filter(|field| field.tag().is_some()).count();

    quote! {
        impl crate::MaximumAllocationSize for #name {
            fn maximum_allocation_size(&self) -> Result<usize, crate::Error> {
                let mut total: usize = crate::tag_buffer_allowance(#tagged);
                #(total += self.#sized.maximum_allocation_size()?;)*
                Ok(total)
            }
        }
    }
}

fn common_struct(
    parent: Option<&Field>,
    module: &syn::Path,
    name: &Type,
    fields: &[Field],
    include_tag: bool,
) -> TokenStream {
    let declaration = declaration(parent, module, name, fields, &[], include_tag);
    let conversion = conversion(module, parent, name, fields, include_tag);
    if !include_tag {
        return quote!(#declaration #conversion);
    }

    let builders = builders(parent, module, name, fields, &[]);
    let maximum_allocation_size = maximum_allocation_size(name, fields, include_tag);
    quote! {
        #declaration
        #builders
        #maximum_allocation_size
        #conversion
    }
}

fn root(messages: &[Message], include_tag: bool) -> Vec<TokenStream> {
    let mut modules = Vec::with_capacity(messages.len());
    for message in messages {
        modules.push(root_message_struct(message, include_tag));
    }
    modules
}

/// `Request` and `Response` tie each request to its response, by API key. A key
/// with only one of the two generated has neither.
fn pairings(messages: &[Message]) -> Vec<TokenStream> {
    let mut by_key: BTreeMap<i16, (Option<Type>, Option<Type>)> = BTreeMap::new();
    for message in messages {
        let pair = by_key.entry(message.api_key()).or_default();
        let slot = match message.kind() {
            MessageKind::Request => &mut pair.0,
            MessageKind::Response => &mut pair.1,
        };
        let earlier = slot.replace(message.type_name());
        assert!(
            earlier.is_none(),
            "two {:?} for API key {}",
            message.kind(),
            message.api_key()
        );
    }

    let mut paired = Vec::new();
    for pair in by_key.into_values() {
        let (Some(request), Some(response)) = pair else {
            continue;
        };
        paired.push(quote! {
            impl Request for #request {
                type Response = #response;
            }

            impl Response for #response {
                type Request = #request;
            }
        });
    }
    paired
}

/// A request matches a frame or a typed message carrying its API key, which is
/// how a route is chosen.
fn matcher(name: &Type) -> TokenStream {
    let context = quote!(ctx: &rama::Context<State>);
    let extensions = quote!(ext: Option<&mut rama::context::Extensions>);
    quote! {
        impl<State> rama::matcher::Matcher<State, Frame> for #name {
            fn matches(&self, #extensions, #context, req: &Frame) -> bool {
                req.api_key().is_ok_and(|api_key| api_key == Self::KEY)
            }
        }

        impl<State, T> rama::matcher::Matcher<State, T> for #name
        where
            T: ApiKey,
        {
            fn matches(&self, #extensions, #context, req: &T) -> bool {
                T::KEY == Self::KEY
            }
        }
    }
}

fn process(messages: &[Message], include_tag: bool) -> TokenStream {
    let body_enum = body_enum(messages, include_tag);
    let root = root(messages, include_tag);
    if !include_tag {
        return quote! {
            mod mezzanine {
                #(#root)*

                #body_enum
            }
        };
    }

    let names: Vec<Type> = messages.iter().map(Message::type_name).collect();
    let modules: Vec<syn::Path> = names.iter().map(module_of).collect();
    let accessors = names.iter().map(|name| {
        let accessor = format!("As{}", spelled(name)).to_case(Case::Snake);
        format_ident!("{accessor}")
    });
    let pairings = pairings(messages);
    let matchers = messages
        .iter()
        .filter(|message| message.kind() == MessageKind::Request)
        .map(|message| matcher(&message.type_name()));

    quote! {
        #(#root)*

        #body_enum

        #(#pairings)*

        #(#matchers)*

        impl Body {
            #(
                pub fn #accessors(self) -> Option<#modules::#names> {
                    if let Self::#names(value) = self {
                        Some(value)
                    } else {
                        None
                    }
                }
            )*

            pub fn api_key(&self) -> i16 {
                match self {
                    #(Self::#names(_) => #names::KEY,)*
                }
            }

            pub fn api_name(&self) -> &str {
                match self {
                    #(Self::#names(_) => #names::NAME,)*
                }
            }
        }

        impl crate::MaximumAllocationSize for Body {
            fn maximum_allocation_size(&self) -> Result<usize, crate::Error> {
                match self {
                    #(Self::#names(message) => message.maximum_allocation_size(),)*
                }
            }
        }
    }
}

fn all(pattern: &str) -> Result<Vec<Message>> {
    let mut messages = Vec::new();
    for found in glob::glob(pattern)? {
        let path = found?;
        println!("cargo::rerun-if-changed={}", path.display());
        let descriptor = read_value(path)?;
        messages.push(Message::try_from(&Wv::from(&descriptor))?);
    }
    Ok(messages)
}

/// A field's metadata, with its children: those it declares, or those of the
/// common structure its type names.
fn each_field_meta(
    field: &Field,
    common_structs: &Option<HashMap<Type, &CommonStruct>>,
) -> TokenStream {
    let shared = || {
        let named = common_structs.as_ref()?.get(&field.kind().type_name())?;
        Some(named.fields().as_slice())
    };
    let children = field
        .fields()
        .or_else(shared)
        .unwrap_or_default()
        .iter()
        .map(|child| each_field_meta(child, common_structs));

    let name = field.name().to_case(Case::Snake);
    let version = field.versions();
    let nullable = OptionWrapper::from(field.nullable());
    let kind = field.kind().name();
    let tag = OptionWrapper::from(field.tag());
    let tagged = OptionWrapper::from(field.tagged());
    let meta = quote! {
        kodansu_model::FieldMeta {
            version: #version,
            nullable: #nullable,
            kind: kodansu_model::KindMeta(#kind),
            tag: #tag,
            tagged: #tagged,
            fields: &[#(#children),*],
        }
    };
    quote!((#name, &#meta))
}

fn each_message_meta(message: &Message) -> TokenStream {
    let common_structs = message.common_structs().map(|declared| {
        let by_type = declared
            .iter()
            .map(|structure| (structure.type_name(), structure));
        by_type.collect::<HashMap<_, _>>()
    });
    let children = message
        .fields()
        .iter()
        .map(|field| each_field_meta(field, &common_structs));

    let name = message.name();
    let api_key = message.api_key();
    let version = message.version();
    let message_kind = message.kind();
    let meta = quote! {
        kodansu_model::MessageMeta {
            name: #name,
            api_key: #api_key,
            version: #version,
            message_kind: #message_kind,
            fields: &[#(#children),*],
        }
    };
    quote!((#name, &#meta))
}

fn message_meta(messages: &[Message]) -> TokenStream {
    let count = messages.len();
    let entries = messages.iter().map(each_message_meta);
    quote! {
        pub static MESSAGE_META: [(&str, &kodansu_model::MessageMeta); #count] = [#(#entries,)*];
    }
}

/// Generates `generate.rs` from the descriptors of every API key the broker
/// listens for: its request and its response alike, since only a request names
/// its listeners.
pub fn main() {
    let mut messages =
        all("message/[A-Z]*Re[qs]*.json").unwrap_or_else(|error| panic!("all: {error:?}"));

    let served: BTreeSet<i16> = messages
        .iter()
        .filter(|message| {
            let listeners = message.listeners().unwrap_or_default();
            listeners.contains(&Listener::Broker)
        })
        .map(Message::api_key)
        .collect();
    messages.retain(|message| served.contains(&message.api_key()) && !message.fields().is_empty());

    let tagged = process(&messages, true);
    let untagged = process(&messages, false);
    let meta = message_meta(&messages);
    let source = quote!(#tagged #untagged #meta).to_string();

    let parsed = syn::parse_file(&source).unwrap_or_else(|_| panic!("{source}"));
    let out_dir = env::var_os("OUT_DIR").expect("cargo sets OUT_DIR for a build script");
    let destination = Path::new(&out_dir).join("generate.rs");
    fs::write(&destination, prettyplease::unparse(&parsed))
        .unwrap_or_else(|error| panic!("{}: {error}", destination.display()));

    println!("cargo::rerun-if-changed=build.rs");
}

struct OptionWrapper<T>(Option<T>);

impl<T> From<Option<T>> for OptionWrapper<T> {
    fn from(value: Option<T>) -> Self {
        OptionWrapper(value)
    }
}

impl<T: ToTokens> ToTokens for OptionWrapper<T> {
    fn to_tokens(&self, tokens: &mut TokenStream) {
        let OptionWrapper(wrapped) = self;
        let written = match wrapped {
            Some(value) => quote! { Some(#value) },
            None => quote! { None },
        };
        tokens.extend(written);
    }
}
