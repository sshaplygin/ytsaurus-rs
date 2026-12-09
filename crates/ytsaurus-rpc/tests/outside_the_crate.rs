//! The interface as a different crate sees it.
//!
//! `#[non_exhaustive]` has an effect only in a crate that uses this crate,
//! thus these tests are an integration test. Each `match` names each variant.
//! Thus, without the attribute, its `_` arm is unreachable, and
//! `deny(unreachable_patterns)` makes that arm a compile error. Each struct
//! pattern names each field and must also have `..`.
//! `clippy::rest_pat_in_fully_bound_structs` rejects that `..` on a struct
//! without the attribute.
//!
//! The `compile_fail` doctests in `src/non_exhaustive_variants.rs` are the
//! check of the struct variants of `WireError` and `PacketError`. No lint of
//! rustc or of clippy reports a `..` that is not necessary in a variant
//! pattern.

#![deny(unreachable_patterns)]
#![deny(clippy::rest_pat_in_fully_bound_structs)]

use bytes::Bytes;
use ytsaurus_rpc::bus::Bus;
use ytsaurus_rpc::bus::packet::PacketType;
use ytsaurus_rpc::client::RowModificationType;
use ytsaurus_rpc::guid::ParseGuidError;
use ytsaurus_rpc::rpc::{MessageType, RequestHeaderBuilder};
use ytsaurus_rpc::{UnversionedValue, Value, ValueType};

/// `api_service.proto` has the three variants that this test names. The C++
/// `ERowModificationType` (`yt/yt/client/api/public.h`) also has
/// `VersionedWrite = 2`, and the proto can get that variant.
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

/// The `EValueType` of upstream has more than the eight types that a row has
/// here.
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

/// The `EMessageType` of upstream also has `StreamingPayload` and
/// `StreamingFeedback`. The server also owns `EPacketType`.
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

/// `TUnversionedValue` has a flags byte in which `aggregate` is one bit.
/// `TRequestHeader` has fields that the builder does not set at this time.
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

/// A connected `Bus` can transmit what its handshake negotiated. This test
/// makes no connection: the compiler examines the pattern.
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

/// `ParseGuidError` can get fields that tell what was incorrect in the text.
/// In a crate that uses this crate, only a parse makes it, and a pattern on
/// it must have `..`.
#[test]
fn a_pattern_on_a_guid_parse_error_needs_a_rest() {
    let ParseGuidError { .. } = "not-a-guid".parse::<ytsaurus_rpc::Guid>().unwrap_err();
}
