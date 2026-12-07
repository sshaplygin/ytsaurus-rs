//! The interface as another crate sees it.
//!
//! `#[non_exhaustive]` only bites outside the defining crate, so these are an
//! integration test. Each `match` names every variant, so without the
//! attribute its `_` arm is unreachable, which `deny(unreachable_patterns)`
//! makes a compile error; each struct pattern names every field and still
//! needs `..`, which `clippy::rest_pat_in_fully_bound_structs` rejects on a
//! struct without it.
//!
//! The struct variants of `WireError` and `PacketError` are checked by the
//! `compile_fail` doctests in `src/non_exhaustive_variants.rs` instead: no
//! lint, rustc's or clippy's, flags a `..` that a variant pattern does not
//! need.

#![deny(unreachable_patterns)]
#![deny(clippy::rest_pat_in_fully_bound_structs)]

use bytes::Bytes;
use ytsaurus_rpc::bus::Bus;
use ytsaurus_rpc::bus::packet::PacketType;
use ytsaurus_rpc::client::RowModificationType;
use ytsaurus_rpc::guid::ParseGuidError;
use ytsaurus_rpc::rpc::{MessageType, RequestHeaderBuilder};
use ytsaurus_rpc::{UnversionedValue, Value, ValueType};

/// `api_service.proto` has the three variants named here; the C++
/// `ERowModificationType` (`yt/yt/client/api/public.h`) also has
/// `VersionedWrite = 2`, which the proto may gain.
#[test]
fn a_match_on_a_row_modification_type_needs_a_wildcard_arm() {
    fn name(kind: RowModificationType) -> &'static str {
        match kind {
            RowModificationType::Write => "write",
            RowModificationType::Delete => "delete",
            RowModificationType::WriteAndLock => "write and lock",
            _ => "unknown",
        }
    }
    assert_eq!(name(RowModificationType::Delete), "delete");
}

/// Upstream's `EValueType` has more than the eight types a row carries here.
#[test]
fn a_match_on_a_value_or_its_type_needs_a_wildcard_arm() {
    fn kind(value: &Value) -> &'static str {
        match value {
            Value::Null => "null",
            Value::Int64(_) | Value::Uint64(_) | Value::Double(_) => "number",
            Value::Boolean(_) => "boolean",
            Value::String(_) => "string",
            Value::Any(_) | Value::Composite(_) => "yson",
            _ => "unknown",
        }
    }
    fn type_kind(value_type: ValueType) -> &'static str {
        match value_type {
            ValueType::Null => "null",
            ValueType::Int64 | ValueType::Uint64 | ValueType::Double => "number",
            ValueType::Boolean => "boolean",
            ValueType::String => "string",
            ValueType::Any | ValueType::Composite => "yson",
            _ => "unknown",
        }
    }
    let value = Value::Composite(Bytes::from_static(b"[1]"));
    assert_eq!(
        (kind(&value), type_kind(value.value_type())),
        ("yson", "yson")
    );
}

/// Upstream's `EMessageType` also has `StreamingPayload` and
/// `StreamingFeedback`; `EPacketType` belongs to the server too.
#[test]
fn a_match_on_a_message_or_packet_type_needs_a_wildcard_arm() {
    fn message(kind: MessageType) -> &'static str {
        match kind {
            MessageType::Request => "request",
            MessageType::RequestCancelation => "cancelation",
            MessageType::Response => "response",
            _ => "unknown",
        }
    }
    fn packet(kind: PacketType) -> &'static str {
        match kind {
            PacketType::Message => "message",
            PacketType::Ack => "ack",
            PacketType::SslAck => "ssl ack",
            _ => "unknown",
        }
    }
    assert_eq!(
        (message(MessageType::Response), packet(PacketType::Ack)),
        ("response", "ack")
    );
}

/// `TUnversionedValue` carries a flags byte of which `aggregate` is one bit,
/// and `TRequestHeader` has fields the builder does not set yet.
#[test]
fn a_pattern_on_a_value_or_a_header_builder_needs_a_rest() {
    let UnversionedValue {
        id,
        aggregate,
        value,
        ..
    } = UnversionedValue::new(3, Value::Int64(7));
    assert_eq!((id, aggregate, value), (3, false, Value::Int64(7)));

    let RequestHeaderBuilder {
        request_id: _,
        service,
        method,
        timeout,
        mutation_id,
        retry,
        user,
        token,
        ..
    } = RequestHeaderBuilder::new("ApiService", "LookupRows");
    assert_eq!(
        (service.as_str(), method.as_str()),
        ("ApiService", "LookupRows")
    );
    assert_eq!((timeout, mutation_id, retry), (None, None, false));
    assert_eq!((user, token), (None, None));
}

/// A connected `Bus` can carry what its handshake negotiated. No connection is
/// made here: the pattern is what is checked, at compile time.
#[test]
fn a_pattern_on_a_bus_needs_a_rest() {
    fn parts(bus: Bus) -> ytsaurus_rpc::Guid {
        let Bus {
            reader: _,
            writer: _,
            connection_id,
            ..
        } = bus;
        connection_id
    }
    let _: fn(Bus) -> ytsaurus_rpc::Guid = parts;
}

/// `ParseGuidError` can gain fields that say what was wrong with the text;
/// outside the crate only parsing produces it, and a pattern on it needs `..`.
#[test]
fn a_pattern_on_a_guid_parse_error_needs_a_rest() {
    let ParseGuidError { .. } = "not-a-guid".parse::<ytsaurus_rpc::Guid>().unwrap_err();
}
