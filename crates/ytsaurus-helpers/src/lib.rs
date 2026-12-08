//! Derive macros for [`ytsaurus-client`](https://docs.rs/ytsaurus-client).
//!
//! A Rust struct gives the shape of the rows of a job. A table schema gives
//! the same shape to the cluster. A schema that a person writes by hand a
//! second time can disagree with the struct. [`macro@TableRow`] reads the
//! struct.
//!
//! ```ignore
//! use ytsaurus_client::TableRow;
//!
//! #[derive(TableRow)]
//! struct Visit<'a> {
//!     #[yt(key)]
//!     host: &'a str,               // utf8, required, sorted
//!     size: i64,                   // int64, required
//!     referrer: Option<&'a str>,   // utf8, optional — the Rust type says so
//! }
//!
//! client.create_table("//tmp/visits", &Visit::table_schema())?;
//! ```
//!
//! An example with most of the attributes that [`macro@TableRow`] reads:
//!
//! ```ignore
//! #[derive(TableRow)]
//! #[yt(unique_keys)]
//! struct Session {
//!     #[yt(key)]
//!     user_id: i64,
//!     #[yt(key)]
//!     started_at: i64,
//!     #[yt(name = "duration_s")]
//!     duration: i64,
//!     #[yt(column_type = "any")]
//!     details: ytsaurus_client::yson_build::YsonValue,
//!     #[yt(skip)]
//!     cached: usize,
//! }
//! ```
//!
//! No code of this crate runs on a cluster. The compiler loads a
//! procedural-macro crate, and the crate adds nothing to the binary of a
//! worker.

use proc_macro::TokenStream;
use quote::{format_ident, quote};
use syn::{Data, DeriveInput, Fields, GenericArgument, PathArguments, Type, parse_macro_input};

/// Derives a YTsaurus table schema from the fields of a struct.
///
/// Each field gives one column with its name, in declaration sequence. The
/// Rust type sets the column type. Only `Option<T>` makes a column optional.
/// A type that is not in the table is a compile error that names the field.
///
/// | Rust | column type |
/// | --- | --- |
/// | `i8` `i16` `i32` `i64` / `u8` `u16` `u32` `u64` | `int8` … `int64` / `uint8` … `uint64` |
/// | `f32` / `f64` / `bool` | `float` / `double` / `boolean` |
/// | `String`, `&str`, `Cow<str>` | `utf8` |
/// | `Vec<u8>`, `&[u8]` | `string` (YTsaurus strings are arbitrary bytes) |
/// | `YsonValue` | `any` |
/// | `Option<T>` | `T`, not required |
///
/// Most attributes are in the [`ytsaurus-helpers` docs](https://docs.rs/ytsaurus-helpers).
/// On the struct, `#[yt(non_strict)]` lets rows have columns that are not in
/// the schema, and `#[yt(crate_path = "::path::to::ytsaurus_client")]` is for
/// a renamed dependency. `#[yt(unique_keys)]` means that no two rows have the
/// same key, and a key is necessary. On a field, `#[yt(key)]` makes a key
/// column, sorted ascending. Key fields must be first: the cluster accepts
/// only keys that are a prefix, thus the macro gives the error first and names
/// the field. `#[yt(name = "…")]` sets the column name, `#[yt(skip)]` gives
/// the field no column, and `#[yt(column_type = "…")]` sets the column type
/// by its wire name (necessary for a type that is not in the table).
#[proc_macro_derive(TableRow, attributes(yt))]
pub fn derive_table_row(input: TokenStream) -> TokenStream {
    let input = parse_macro_input!(input as DeriveInput);
    expand(&input)
        .unwrap_or_else(syn::Error::into_compile_error)
        .into()
}

/// The options that a `#[yt(...)]` on the struct can have.
struct StructOptions {
    strict: bool,
    unique_keys: bool,
    crate_path: syn::Path,
}

/// The options that a `#[yt(...)]` on a field can have.
#[derive(Default)]
struct FieldOptions {
    key: bool,
    skip: bool,
    name: Option<String>,
    column_type: Option<(String, proc_macro2::Span)>,
}

fn expand(input: &DeriveInput) -> syn::Result<proc_macro2::TokenStream> {
    let options = struct_options(input)?;
    let fields = named_fields(input)?;

    let mut columns = Vec::new();
    let mut names: Vec<(String, proc_macro2::Span)> = Vec::new();
    let mut keys_ended = false;
    let mut any_key = false;

    for field in fields {
        let ident = field.ident.as_ref().expect("named fields only");
        let span = ident.span();
        let field_options = field_options(field)?;

        if field_options.skip {
            continue;
        }

        let name = field_options.name.unwrap_or_else(|| ident.to_string());
        if let Some((first, _)) = names.iter().find(|(seen, _)| *seen == name) {
            return Err(syn::Error::new(
                span,
                format!(
                    "two columns would be named {first:?}; \
                     a table cannot have duplicate column names"
                ),
            ));
        }
        names.push((name.clone(), span));

        // The cluster: "Key columns must form a prefix of schema". A check
        // here names the field. Without the check, the cluster returns error
        // 314 when the client makes the table.
        if field_options.key {
            if keys_ended {
                return Err(syn::Error::new(
                    span,
                    "key columns must be the first fields of the struct; \
                     move this field up, or drop #[yt(key)]",
                ));
            }
            any_key = true;
        } else {
            keys_ended = true;
        }

        let (column_type, optional) = match &field_options.column_type {
            // With an explicit column type, `Option<T>` continues to make the
            // column optional. The attribute names the type and does not set
            // if the column is optional.
            Some((name, span)) => (
                named_column_type(name, *span)?,
                option_inner(&field.ty).is_some(),
            ),
            None => {
                column_type_of(&field.ty).ok_or_else(|| unsupported_type(&field.ty, span, &name))?
            }
        };

        let krate = &options.crate_path;
        let variant = format_ident!("{}", column_type);
        // Three types do not give a required column. The cluster answers
        // `Column of type "any" cannot be "required"` and `Null type cannot
        // be required`.
        // Each of these types means that a value is possibly not there.
        let required = if optional || NEVER_REQUIRED.contains(&column_type) {
            quote!()
        } else {
            quote!(.required())
        };
        let key = if field_options.key {
            quote!(.key())
        } else {
            quote!()
        };

        columns.push(quote! {
            #krate::Column::new(#name, #krate::ColumnType::#variant) #required #key
        });
    }

    if options.unique_keys && !any_key {
        return Err(syn::Error::new_spanned(
            &input.ident,
            "unique_keys promises no two rows share a key, but no field is #[yt(key)]",
        ));
    }

    let krate = &options.crate_path;
    let name = &input.ident;
    let (impl_generics, ty_generics, where_clause) = input.generics.split_for_impl();

    let non_strict = if options.strict {
        quote!()
    } else {
        quote!(.non_strict())
    };
    let unique_keys = if options.unique_keys {
        quote!(.with_unique_keys(true))
    } else {
        quote!()
    };

    Ok(quote! {
        #[automatically_derived]
        impl #impl_generics #krate::TableRow for #name #ty_generics #where_clause {
            fn table_schema() -> #krate::TableSchema {
                #krate::TableSchema::new([ #(#columns),* ]) #non_strict #unique_keys
            }
        }
    })
}

/// The named fields of a struct, or an error that tells the cause.
fn named_fields(input: &DeriveInput) -> syn::Result<impl Iterator<Item = &syn::Field>> {
    let Data::Struct(data) = &input.data else {
        return Err(syn::Error::new_spanned(
            &input.ident,
            "TableRow describes a table's columns, so it can only be derived for a struct",
        ));
    };

    let Fields::Named(named) = &data.fields else {
        return Err(syn::Error::new_spanned(
            &input.ident,
            "a table's columns have names, so TableRow needs a struct with named fields",
        ));
    };

    Ok(named.named.iter())
}

fn struct_options(input: &DeriveInput) -> syn::Result<StructOptions> {
    let mut options = StructOptions {
        strict: true,
        unique_keys: false,
        crate_path: syn::parse_quote!(::ytsaurus_client),
    };

    for attr in input.attrs.iter().filter(|a| a.path().is_ident("yt")) {
        attr.parse_nested_meta(|meta| {
            if meta.path.is_ident("non_strict") {
                options.strict = false;
            } else if meta.path.is_ident("unique_keys") {
                options.unique_keys = true;
            } else if meta.path.is_ident("crate_path") {
                let value: syn::LitStr = meta.value()?.parse()?;
                options.crate_path = value.parse()?;
            } else {
                return Err(meta.error(
                    "unknown option; the struct takes non_strict, unique_keys and crate_path",
                ));
            }
            Ok(())
        })?;
    }

    Ok(options)
}

fn field_options(field: &syn::Field) -> syn::Result<FieldOptions> {
    let mut options = FieldOptions::default();

    for attr in field.attrs.iter().filter(|a| a.path().is_ident("yt")) {
        attr.parse_nested_meta(|meta| {
            if meta.path.is_ident("key") {
                options.key = true;
            } else if meta.path.is_ident("skip") {
                options.skip = true;
            } else if meta.path.is_ident("name") {
                let value: syn::LitStr = meta.value()?.parse()?;
                options.name = Some(value.value());
            } else if meta.path.is_ident("column_type") {
                let value: syn::LitStr = meta.value()?.parse()?;
                options.column_type = Some((value.value(), value.span()));
            } else {
                return Err(
                    meta.error("unknown option; a field takes key, skip, name and column_type")
                );
            }
            Ok(())
        })?;
    }

    Ok(options)
}

/// The `ColumnType` variants for which the derive makes no required column.
const NEVER_REQUIRED: &[&str] = &["Any", "Null", "Void"];

/// Each column type that the derive knows, by wire name and `ColumnType`
/// variant.
///
/// The wire names are the `type` spelling. The list also accepts `bool` and
/// `yson`, which are the `type_v3` spellings of `boolean` and `any`. Thus a
/// user who writes the other spelling gets no error.
const TYPE_NAMES: &[(&str, &str)] = &[
    ("int8", "Int8"),
    ("int16", "Int16"),
    ("int32", "Int32"),
    ("int64", "Int64"),
    ("uint8", "Uint8"),
    ("uint16", "Uint16"),
    ("uint32", "Uint32"),
    ("uint64", "Uint64"),
    ("float", "Float"),
    ("double", "Double"),
    ("boolean", "Boolean"),
    ("bool", "Boolean"),
    ("string", "String"),
    ("utf8", "Utf8"),
    ("any", "Any"),
    ("yson", "Any"),
    ("date", "Date"),
    ("datetime", "Datetime"),
    ("timestamp", "Timestamp"),
    ("interval", "Interval"),
    ("date32", "Date32"),
    ("datetime64", "Datetime64"),
    ("timestamp64", "Timestamp64"),
    ("interval64", "Interval64"),
    ("json", "Json"),
    ("uuid", "Uuid"),
    ("void", "Void"),
    ("null", "Null"),
];

fn named_column_type(name: &str, span: proc_macro2::Span) -> syn::Result<&'static str> {
    TYPE_NAMES
        .iter()
        .find(|(wire, _)| *wire == name)
        .map(|(_, variant)| *variant)
        .ok_or_else(|| {
            let known: Vec<&str> = TYPE_NAMES.iter().map(|(wire, _)| *wire).collect();
            syn::Error::new(
                span,
                format!(
                    "{name:?} is not a column type; try one of {}",
                    known.join(", ")
                ),
            )
        })
}

/// Converts a Rust type to a `ColumnType` variant, and tells if the type is
/// optional.
///
/// The check is syntactic by necessity, because a derive macro gets tokens,
/// not types. Thus the function identifies `Vec<u8>` by its spelling. It
/// does not identify a type alias for `Vec<u8>`, and
/// `#[yt(column_type = "…")]` is for that case.
fn column_type_of(ty: &Type) -> Option<(&'static str, bool)> {
    if let Some(inner) = option_inner(ty) {
        // Option<Option<T>> has no meaning in a schema: a column is there or
        // it is not there.
        if option_inner(inner).is_some() {
            return None;
        }
        return Some((simple_column_type(inner)?, true));
    }
    Some((simple_column_type(ty)?, false))
}

fn simple_column_type(ty: &Type) -> Option<&'static str> {
    match ty {
        // `&str`, `&[u8]`, `&&str`: for a column, the reference is not a part
        // of the type.
        Type::Reference(reference) => simple_column_type(&reference.elem),
        // `[u8]` and `[u8; N]`.
        Type::Slice(slice) => is_u8(&slice.elem).then_some("String"),
        Type::Array(array) => is_u8(&array.elem).then_some("String"),
        Type::Path(path) => {
            let segment = path.path.segments.last()?;
            let name = segment.ident.to_string();

            match name.as_str() {
                "i8" => Some("Int8"),
                "i16" => Some("Int16"),
                "i32" => Some("Int32"),
                "i64" => Some("Int64"),
                "u8" => Some("Uint8"),
                "u16" => Some("Uint16"),
                "u32" => Some("Uint32"),
                "u64" => Some("Uint64"),
                "f32" => Some("Float"),
                "f64" => Some("Double"),
                "bool" => Some("Boolean"),
                // A Rust `String` is always UTF-8, thus its column type is
                // `utf8`. Bytes that are not text are `Vec<u8>`, and their
                // column type is `string`.
                "String" | "str" => Some("Utf8"),
                "YsonValue" => Some("Any"),
                "Vec" => generic_argument(segment)
                    .filter(|arg| is_u8(arg))
                    .map(|_| "String"),
                "Cow" => {
                    // Cow<'a, str> and Cow<'a, [u8]>: the lifetime is first.
                    let PathArguments::AngleBracketed(args) = &segment.arguments else {
                        return None;
                    };
                    args.args
                        .iter()
                        .find_map(|arg| match arg {
                            GenericArgument::Type(ty) => Some(ty),
                            _ => None,
                        })
                        .and_then(simple_column_type)
                }
                _ => None,
            }
        }
        _ => None,
    }
}

fn option_inner(ty: &Type) -> Option<&Type> {
    let Type::Path(path) = ty else { return None };
    let segment = path.path.segments.last()?;
    (segment.ident == "Option").then(|| generic_argument(segment))?
}

fn generic_argument(segment: &syn::PathSegment) -> Option<&Type> {
    let PathArguments::AngleBracketed(args) = &segment.arguments else {
        return None;
    };
    args.args.iter().find_map(|arg| match arg {
        GenericArgument::Type(ty) => Some(ty),
        _ => None,
    })
}

fn is_u8(ty: &Type) -> bool {
    matches!(ty, Type::Path(path) if path.path.is_ident("u8"))
}

fn unsupported_type(ty: &Type, span: proc_macro2::Span, column: &str) -> syn::Error {
    let rendered = quote!(#ty).to_string();
    let hint = if option_inner(ty).and_then(option_inner).is_some() {
        "Option<Option<T>> has no meaning in a schema: a column is either there or it is not"
    } else {
        "supported types are the integers, f32/f64, bool, String/&str, Vec<u8>/&[u8] and \
         YsonValue, each optionally wrapped in Option; \
         for anything else say what you mean with #[yt(column_type = \"…\")], \
         or drop the field with #[yt(skip)]"
    };

    syn::Error::new(
        span,
        format!("cannot infer a column type for {column:?} from `{rendered}`: {hint}"),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use syn::parse_str;

    fn infer(rust: &str) -> Option<(&'static str, bool)> {
        column_type_of(&parse_str::<Type>(rust).expect("a type"))
    }

    #[test]
    fn integers_map_to_their_own_width() {
        assert_eq!(infer("i8"), Some(("Int8", false)));
        assert_eq!(infer("i16"), Some(("Int16", false)));
        assert_eq!(infer("i32"), Some(("Int32", false)));
        assert_eq!(infer("i64"), Some(("Int64", false)));
        assert_eq!(infer("u8"), Some(("Uint8", false)));
        assert_eq!(infer("u64"), Some(("Uint64", false)));
    }

    #[test]
    fn floats_keep_their_precision() {
        assert_eq!(infer("f32"), Some(("Float", false)));
        assert_eq!(infer("f64"), Some(("Double", false)));
    }

    /// The difference that all of the codec keeps. A Rust `String` is text
    /// and a `Vec<u8>` is bytes, and YTsaurus has a different column type
    /// for each.
    #[test]
    fn text_and_bytes_do_not_collapse_into_one_type() {
        assert_eq!(infer("String"), Some(("Utf8", false)));
        assert_eq!(infer("&str"), Some(("Utf8", false)));
        assert_eq!(infer("&'a str"), Some(("Utf8", false)));
        assert_eq!(infer("Cow<'a, str>"), Some(("Utf8", false)));

        assert_eq!(infer("Vec<u8>"), Some(("String", false)));
        assert_eq!(infer("&[u8]"), Some(("String", false)));
        assert_eq!(infer("&'a [u8]"), Some(("String", false)));
        assert_eq!(infer("[u8; 16]"), Some(("String", false)));
        assert_eq!(infer("Cow<'a, [u8]>"), Some(("String", false)));
    }

    #[test]
    fn option_is_the_one_source_of_optionality() {
        assert_eq!(infer("Option<i64>"), Some(("Int64", true)));
        assert_eq!(infer("Option<&'a str>"), Some(("Utf8", true)));
        assert_eq!(infer("Option<Vec<u8>>"), Some(("String", true)));
        assert_eq!(infer("bool"), Some(("Boolean", false)));
    }

    #[test]
    fn a_doubly_optional_column_is_refused() {
        // A column is present or it is not present. There is no second layer
        // that the schema can show.
        assert_eq!(infer("Option<Option<i64>>"), None);
    }

    #[test]
    fn a_qualified_path_is_still_recognised() {
        assert_eq!(infer("std::string::String"), Some(("Utf8", false)));
        assert_eq!(infer("ytsaurus_yson::YsonValue"), Some(("Any", false)));
        assert_eq!(infer("core::option::Option<i64>"), Some(("Int64", true)));
    }

    #[test]
    fn a_type_with_no_column_shape_is_refused() {
        // For each of these types, the macro can only guess a column type. A
        // guess in a schema is incorrect data, and the cluster then makes
        // each write obey it.
        assert_eq!(infer("Vec<i64>"), None);
        assert_eq!(infer("HashMap<String, i64>"), None);
        assert_eq!(infer("MyStruct"), None);
        assert_eq!(infer("(i64, i64)"), None);
        assert_eq!(infer("Vec<Vec<u8>>"), None);
    }

    #[test]
    fn every_wire_name_names_a_variant() {
        for (wire, variant) in TYPE_NAMES {
            assert_eq!(
                named_column_type(wire, proc_macro2::Span::call_site()).unwrap(),
                *variant
            );
        }
    }

    #[test]
    fn an_unknown_wire_name_lists_the_known_ones() {
        let err =
            named_column_type("int128", proc_macro2::Span::call_site()).expect_err("must refuse");
        let message = err.to_string();
        assert!(message.contains("int128"), "{message}");
        assert!(message.contains("int64"), "{message}");
    }
}
