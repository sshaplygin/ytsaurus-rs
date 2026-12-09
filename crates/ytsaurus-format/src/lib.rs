//! The data encoding at the boundary of a YTsaurus table or worker.
//!
//! The operation and table APIs of `ytsaurus-client` and the worker APIs of
//! `ytsaurus-job` share [`DataFormat`]. Because one small crate has that
//! selection, a launcher and its worker use the same value. They do not use
//! two sets of format options that look the same and can become different.
//!
//! The enum is non-exhaustive. Thus a new YTsaurus format is a
//! semver-compatible extension, and the compiler tells callers that compare
//! formats to have an arm for future variants.

#![warn(missing_docs)]

use std::collections::BTreeMap;

pub use ytsaurus_skiff::Format as SkiffFormat;
pub use ytsaurus_yson::YsonFormat;

use ytsaurus_yson::{YsonNode, YsonValue};

/// A YTsaurus data format that this crate can use.
///
/// This enum selects the framing and the wire-format declaration that the
/// client sends to the cluster. The representation of the payload stays
/// different for each format by design. YSON callers use bytes (or the
/// serde-based convenience APIs), and Skiff callers use the dynamic schema
/// and value APIs. A common enum must not show those two row models as
/// interchangeable.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum DataFormat {
    /// Text or binary YSON.
    Yson(YsonFormat),
    /// Skiff, which has a schema.
    Skiff(SkiffFormat),
}

impl DataFormat {
    /// The usual format for YTsaurus jobs: binary YSON.
    #[must_use]
    pub const fn binary_yson() -> Self {
        Self::Yson(YsonFormat::Binary)
    }

    /// Text YSON, which a person can read.
    #[must_use]
    pub const fn text_yson() -> Self {
        Self::Yson(YsonFormat::Text)
    }

    /// Selects one of the two YSON encodings explicitly.
    #[must_use]
    pub const fn yson(format: YsonFormat) -> Self {
        Self::Yson(format)
    }

    /// Selects a Skiff format that is validated.
    #[must_use]
    pub fn skiff(format: SkiffFormat) -> Self {
        Self::Skiff(format)
    }

    /// Returns the selected YSON encoding, if this is a YSON format.
    #[must_use]
    pub const fn as_yson(&self) -> Option<YsonFormat> {
        match self {
            Self::Yson(format) => Some(*format),
            Self::Skiff(_) => None,
        }
    }

    /// Returns the selected Skiff declaration, if this is Skiff.
    #[must_use]
    pub const fn as_skiff(&self) -> Option<&SkiffFormat> {
        match self {
            Self::Yson(_) => None,
            Self::Skiff(format) => Some(format),
        }
    }

    /// Renders the YSON `input_format` or `output_format` declaration that
    /// YTsaurus commands and operation specifications accept.
    #[must_use]
    pub fn to_yson(&self) -> YsonValue {
        match self {
            Self::Yson(format) => yson_format(*format),
            Self::Skiff(format) => format.to_yson(),
        }
    }
}

fn yson_format(format: YsonFormat) -> YsonValue {
    let spelling = format.name().as_bytes();
    let mut attributes = BTreeMap::new();
    attributes.insert(
        b"format".to_vec(),
        YsonValue {
            attributes: None,
            node: YsonNode::String(spelling.to_vec()),
        },
    );
    YsonValue {
        attributes: Some(attributes),
        node: YsonNode::String(b"yson".to_vec()),
    }
}

#[cfg(test)]
mod tests {
    use ytsaurus_skiff::{Schema, SchemaRef, WireType};

    use super::*;

    #[test]
    fn yson_variants_render_the_cluster_declarations() {
        assert_eq!(
            ytsaurus_yson::to_string(&DataFormat::binary_yson().to_yson(), YsonFormat::Text)
                .unwrap(),
            "<format=binary>yson"
        );
        assert_eq!(
            ytsaurus_yson::to_string(&DataFormat::text_yson().to_yson(), YsonFormat::Text).unwrap(),
            "<format=text>yson"
        );
    }

    #[test]
    fn skiff_variant_delegates_to_the_validated_format() {
        let skiff = SkiffFormat::new(vec![SchemaRef::Inline(Schema::tuple([Schema::named(
            "value",
            WireType::String32,
        )]))])
        .unwrap();
        let format = DataFormat::skiff(skiff.clone());

        assert_eq!(format.as_yson(), None);
        assert_eq!(format.as_skiff(), Some(&skiff));
        assert_eq!(format.to_yson(), skiff.to_yson());
    }
}
