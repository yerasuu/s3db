//! `#[derive(Entity)]`: implements `s3db::Entity` for a struct with one `key`
//! field, and generates a `<Struct>Indexes` trait with the claim, resolve,
//! release and reindex methods of its `#[entity(index)]` fields. It never
//! touches storage itself: the generated code only calls `Collection` and
//! `SecondaryIndex`, whose contract applies unchanged.
//!
//! Everything it names is an absolute path, because the code lands among
//! whatever the caller has in scope.

use proc_macro::TokenStream;
use quote::{format_ident, quote};
use syn::ext::IdentExt;
use syn::{Data, DeriveInput, Fields, Lit, Meta, parse_macro_input};

/// Container attribute: `#[entity(collection = "...")]`, optional
/// `#[entity(suffix = "...")]` (defaults to `.json`, same as
/// `Collection::new`) and `#[entity(without_history)]`.
struct ContainerArgs {
    collection: String,
    suffix: Option<String>,
    without_history: bool,
}

/// One `#[entity(index)]`/`#[entity(index(segment = "base64"))]` field —
/// `segment` defaults to `Segment::Raw`, the right shape for any index key
/// that isn't base64-encoding something with unsafe characters (a
/// fingerprint, an email). `root`/`kind`/`pointer_field` default to the
/// collection's own prefix, the field's own name, and `"key"` respectively
/// (matching a brand-new index with no prior on-disk shape); set them
/// explicitly to land on the exact key/pointer-field-name an existing
/// hand-written `SecondaryIndex` already uses, so migrating a real entity
/// onto this derive doesn't silently move or reshape any already-stored data.
struct IndexField {
    ident: syn::Ident,
    is_optional: bool,
    segment: Segment,
    root: Option<String>,
    kind: Option<String>,
    pointer_field: Option<syn::Ident>,
}

/// Parsed `#[entity(index(...))]` args, before the `is_optional` check
/// (which needs the field's own type, not available at parse time) turns
/// one of these plus a field into an [`IndexField`].
#[derive(Default)]
struct IndexArgs {
    segment: Segment,
    root: Option<String>,
    kind: Option<String>,
    pointer_field: Option<syn::Ident>,
}

#[derive(Clone, Copy, Default)]
enum Segment {
    #[default]
    Raw,
    Base64,
    Hashed,
}

/// Implements the `s3db::Entity` trait for a struct with named fields (`get`,
/// `put`, `delete`, `list_keys`...), which must also be `Serialize`,
/// `Deserialize`, `Default`, `Send` and `Sync`. The generated code refers to
/// `::s3db`, so the crate using it has to depend on `s3db` under that name.
///
/// With at least one `#[entity(index)]` field it also generates a trait named
/// after the struct, `UserIndexes` for `User`, with its visibility. For a field
/// `email` it has the constant `EMAIL_INDEX` and the methods `claim_email`,
/// `find_by_email`, `release_email`, `reindex_email` and `email_claim_op`. A
/// module other than the struct's imports both traits:
///
/// ```ignore
/// use crate::model::{User, UserIndexes};
/// use s3db::Entity;
/// ```
///
/// Attributes:
///
/// - `#[entity(collection = "...")]` on the struct, required, with an optional
///   `suffix = "..."` (default `.json`), and `without_history` for `put` not to
///   archive the values it replaces (`Collection::without_history`).
/// - `#[entity(key)]` on one field, required: the entry's name.
/// - `#[entity(index)]` on any field, for a unique secondary index, optionally
///   `index(segment = "base64", root = "...", kind = "...", pointer_field = "...")`.
///   `segment` is `"raw"` (the default), `"base64"` or `"hashed"`.
///
/// Key and index fields must be string-like (`as_str()`); an index field may be
/// an `Option` of one. Indexed values are visible in object names, which are not
/// encrypted, unless the segment is `"hashed"`.
///
/// **A hashed index needs the bucket's `s3db::IndexHasher`**, which no constant
/// can hold. For a field `email` with `segment = "hashed"` the trait has the
/// function `email_index(hasher)` in place of `EMAIL_INDEX`, and each of its
/// methods takes `hasher: &IndexHasher` after `cipher` (`email_claim_op` after
/// `&self`): `user.claim_email(backend, cipher, hasher)`,
/// `User::find_by_email(backend, cipher, hasher, raw)`.
///
/// **Writing doesn't maintain indexes.** `put` neither claims nor releases, so
/// `find_by_<field>` finds nothing until `claim_<field>` has run. `delete`
/// doesn't release either. To change an indexed value, `release_<field>` while
/// the struct still holds the old one, then claim the new one. `release_<field>`
/// leaves a value claimed by another entity alone and returns `false`.
/// `reindex_<field>` claims it for every stored entry, after restoring a backup,
/// which has no indexes.
#[proc_macro_derive(Entity, attributes(entity))]
pub fn derive_entity(input: TokenStream) -> TokenStream {
    let input = parse_macro_input!(input as DeriveInput);
    match expand(input) {
        Ok(tokens) => tokens.into(),
        Err(err) => err.to_compile_error().into(),
    }
}

fn expand(input: DeriveInput) -> syn::Result<proc_macro2::TokenStream> {
    let struct_name = &input.ident;
    let container = parse_container_args(&input)?;

    let Data::Struct(data) = &input.data else {
        return Err(syn::Error::new_spanned(
            &input,
            "#[derive(Entity)] only supports structs",
        ));
    };
    let Fields::Named(fields) = &data.fields else {
        return Err(syn::Error::new_spanned(
            &input,
            "#[derive(Entity)] requires named fields",
        ));
    };

    let mut key_field: Option<syn::Ident> = None;
    let mut index_fields = Vec::new();
    for field in &fields.named {
        let ident = field.ident.clone().expect("named field");
        let mut has_key = false;
        let mut index_args: Option<IndexArgs> = None;
        for attr in &field.attrs {
            if !attr.path().is_ident("entity") {
                continue;
            }
            attr.parse_nested_meta(|meta| {
                if meta.path.is_ident("key") {
                    has_key = true;
                    return Ok(());
                }
                if meta.path.is_ident("index") {
                    if meta.input.peek(syn::token::Paren) {
                        let mut segment = Segment::Raw;
                        let mut root = None;
                        let mut kind = None;
                        let mut pointer_field = None;
                        meta.parse_nested_meta(|inner| {
                            if inner.path.is_ident("segment") {
                                let value = inner.value()?;
                                let lit: Lit = value.parse()?;
                                let Lit::Str(s) = lit else {
                                    return Err(syn::Error::new_spanned(
                                        lit,
                                        "segment must be a string literal, expected \"raw\", \"base64\" or \"hashed\"",
                                    ));
                                };
                                segment = match s.value().as_str() {
                                    "base64" => Segment::Base64,
                                    "raw" => Segment::Raw,
                                    "hashed" => Segment::Hashed,
                                    other => {
                                        return Err(syn::Error::new_spanned(
                                            s,
                                            format!(
                                                "unknown segment kind {other:?}, expected \"raw\", \"base64\" or \"hashed\""
                                            ),
                                        ));
                                    }
                                };
                                return Ok(());
                            }
                            if inner.path.is_ident("root") {
                                root = Some(parse_str_value(&inner)?);
                                return Ok(());
                            }
                            if inner.path.is_ident("kind") {
                                kind = Some(parse_str_value(&inner)?);
                                return Ok(());
                            }
                            if inner.path.is_ident("pointer_field") {
                                pointer_field = Some(parse_ident_value(&inner)?);
                                return Ok(());
                            }
                            Err(inner.error("unsupported #[entity(index(...))] key, expected \"segment\", \"root\", \"kind\", or \"pointer_field\""))
                        })?;
                        index_args = Some(IndexArgs { segment, root, kind, pointer_field });
                    } else {
                        index_args = Some(IndexArgs::default());
                    }
                    return Ok(());
                }
                Err(meta.error("unsupported #[entity(...)] attribute"))
            })?;
        }
        if has_key {
            if key_field.is_some() {
                return Err(syn::Error::new_spanned(
                    &field.ident,
                    "only one field may be #[entity(key)]",
                ));
            }
            key_field = Some(ident.clone());
        }
        if let Some(IndexArgs {
            segment,
            root,
            kind,
            pointer_field,
        }) = index_args
        {
            let is_optional = is_option_type(&field.ty);
            index_fields.push(IndexField {
                ident,
                is_optional,
                segment,
                root,
                kind,
                pointer_field,
            });
        }
    }

    let key_field = key_field
        .ok_or_else(|| syn::Error::new_spanned(&input, "#[derive(Entity)] requires one field marked #[entity(key)]"))?;

    let collection_prefix = &container.collection;
    let collection = match &container.suffix {
        Some(suffix) => quote! { ::s3db::Collection::new_with_suffix(#collection_prefix, #suffix) },
        None => quote! { ::s3db::Collection::new(#collection_prefix) },
    };
    let collection = if container.without_history {
        quote! { #collection.without_history() }
    } else {
        collection
    };
    let indexes = expand_indexes(&input, collection_prefix, &index_fields);

    Ok(quote! {
        impl ::s3db::Entity for #struct_name {
            const COLLECTION: ::s3db::Collection = #collection;

            fn entity_key(&self) -> &str {
                self.#key_field.as_str()
            }
        }

        #indexes
    })
}

/// The `<Struct>Indexes` trait and its implementation, or nothing for a struct
/// with no `#[entity(index)]` field.
fn expand_indexes(input: &DeriveInput, collection_prefix: &str, fields: &[IndexField]) -> proc_macro2::TokenStream {
    if fields.is_empty() {
        return proc_macro2::TokenStream::new();
    }
    let struct_name = &input.ident;
    let vis = &input.vis;
    let trait_name = format_ident!("{}Indexes", struct_name.unraw());
    let trait_doc = format!("The indexes of [`{struct_name}`], generated by `#[derive(Entity)]`.");

    let private = quote! { ::s3db::entity::__private };
    let result = quote! { #private::anyhow::Result };
    let string = quote! { ::std::string::String };
    let option = quote! { ::core::option::Option };
    let some = quote! { ::core::option::Option::Some };
    let none = quote! { ::core::option::Option::None };
    let ok = quote! { ::core::result::Result::Ok };
    let future = quote! { ::core::future::Future };
    let access = quote! { backend: &dyn ::s3db::Backend, cipher: &::s3db::Cipher };

    let mut pointers = Vec::new();
    let mut declarations = Vec::new();
    let mut definitions = Vec::new();
    for index in fields {
        let field_ident = &index.ident;
        // `r#type` prints with its prefix, which is no part of the name and
        // can't appear inside a longer identifier.
        let plain_ident = field_ident.unraw();
        let field_name = plain_ident.to_string();
        let const_name = format_ident!("{}_INDEX", field_name.to_uppercase());
        let pointer_name = format_ident!("__{}{}Pointer", struct_name.unraw(), to_camel(&field_name));
        // Never bare `collection_prefix`: `Collection::list_names` scans its
        // whole prefix *recursively* (no directory boundary in an S3-style
        // key space), so an index nested directly under the entity's own
        // collection would get silently swept up by `list_keys`/`list_all`
        // as if it were a real stored entity. `.index` is a sibling prefix,
        // structurally outside that scan, not a subpath of it.
        let root = index
            .root
            .clone()
            .unwrap_or_else(|| format!("{collection_prefix}.index"));
        let kind = index.kind.clone().unwrap_or_else(|| field_name.clone());
        let pointer_field = index
            .pointer_field
            .clone()
            .unwrap_or_else(|| syn::Ident::new("key", field_ident.span()));
        let segment = match index.segment {
            Segment::Raw => quote! { ::s3db::Segment::Raw },
            Segment::Base64 => quote! { ::s3db::Segment::Base64 },
            Segment::Hashed => quote! { ::s3db::Segment::Hashed(::core::clone::Clone::clone(hasher)) },
        };
        let is_hashed = matches!(index.segment, Segment::Hashed);
        let index_fn = format_ident!("{}_index", plain_ident);
        // A hashed index is built from the bucket's secret on each call: a
        // constant has nowhere to keep one.
        let hasher_param = if is_hashed {
            quote! { , hasher: &::s3db::IndexHasher }
        } else {
            proc_macro2::TokenStream::new()
        };
        let find_by = format_ident!("find_by_{}", plain_ident);
        let claim = format_ident!("claim_{}", plain_ident);
        let release = format_ident!("release_{}", plain_ident);
        let claim_op = format_ident!("{}_claim_op", plain_ident);
        let reindex = format_ident!("reindex_{}", plain_ident);

        let value_of = |entity: proc_macro2::TokenStream| {
            if index.is_optional {
                quote! { #entity.#field_ident.as_deref() }
            } else {
                quote! { #some(#entity.#field_ident.as_str()) }
            }
        };
        let own_value = value_of(quote! { self });
        let entity_value = value_of(quote! { entity });
        let pointer_to = |entity: proc_macro2::TokenStream| {
            quote! {
                #pointer_name { #pointer_field: #string::from(::s3db::Entity::entity_key(#entity)) }
            }
        };
        let own_pointer = pointer_to(quote! { self });
        let entity_pointer = pointer_to(quote! { entity });
        let this_index = if is_hashed {
            quote! { <Self as #trait_name>::#index_fn(hasher) }
        } else {
            quote! { <Self as #trait_name>::#const_name }
        };

        pointers.push(quote! {
            #[derive(
                ::core::fmt::Debug,
                ::core::default::Default,
                ::core::clone::Clone,
                ::core::cmp::PartialEq,
                #private::serde::Serialize,
                #private::serde::Deserialize,
            )]
            #[serde(crate = "::s3db::entity::__private::serde")]
            struct #pointer_name {
                #pointer_field: #string,
            }
        });

        let index_doc = format!("The index of `{field_name}`.");
        let claim_doc = format!(
            "Claims this entity's `{field_name}`, in a single attempt. `false` if it was already claimed, \
             by this entity too; `true` if it has none. See [`::s3db::SecondaryIndex::claim_once`]."
        );
        let find_doc = format!(
            "The entity whose `{field_name}` is `raw`, looked up in the index. `None` too if the one it \
             points at no longer holds `raw`: a claim outlives the value when its release is skipped or fails."
        );
        let reindex_doc = format!(
            "Claims `{field_name}` for every stored entity that has one, after restoring a backup, which has \
             no indexes. See [`::s3db::SecondaryIndex::reindex`] for a value that is already claimed."
        );
        let release_doc = format!(
            "Releases this entity's `{field_name}`. `false` if another entity holds the claim, which is left \
             alone; `true` once this one doesn't, also when it has none. \
             See [`::s3db::SecondaryIndex::release_if_held_by`]."
        );
        let claim_op_doc = format!(
            "Builds, but doesn't send, a create-only claim of this entity's `{field_name}` for a \
             [`::s3db::txn::run`] batch. `None` if it has none."
        );
        let (index_declaration, index_definition) = if is_hashed {
            let index_doc = format!("The index of `{field_name}`, whose values `hasher` names by their hash.");
            (
                quote! {
                    #[doc = #index_doc]
                    fn #index_fn(hasher: &::s3db::IndexHasher) -> ::s3db::SecondaryIndex;
                },
                quote! {
                    fn #index_fn(hasher: &::s3db::IndexHasher) -> ::s3db::SecondaryIndex {
                        ::s3db::SecondaryIndex::new(#root, #kind, #segment)
                    }
                },
            )
        } else {
            (
                quote! {
                    #[doc = #index_doc]
                    const #const_name: ::s3db::SecondaryIndex;
                },
                quote! {
                    const #const_name: ::s3db::SecondaryIndex = ::s3db::SecondaryIndex::new(#root, #kind, #segment);
                },
            )
        };
        declarations.push(quote! {
            #index_declaration

            #[doc = #claim_doc]
            fn #claim(&self, #access #hasher_param) -> impl #future<Output = #result<bool>> + ::core::marker::Send;

            #[doc = #find_doc]
            fn #find_by(
                #access #hasher_param,
                raw: &str,
            ) -> impl #future<Output = #result<#option<Self>>> + ::core::marker::Send;

            #[doc = #reindex_doc]
            fn #reindex(
                #access #hasher_param
            ) -> impl #future<Output = #result<::s3db::ReindexReport>> + ::core::marker::Send;

            #[doc = #release_doc]
            fn #release(&self, #access #hasher_param) -> impl #future<Output = #result<bool>> + ::core::marker::Send;

            #[doc = #claim_op_doc]
            fn #claim_op(&self #hasher_param) -> #result<#option<::s3db::txn::TxnOp>>;
        });

        definitions.push(quote! {
            #index_definition

            async fn #claim(&self, #access #hasher_param) -> #result<bool> {
                match #own_value {
                    #some(raw) => #this_index.claim_once(backend, cipher, raw, &#own_pointer).await,
                    #none => #ok(true),
                }
            }

            async fn #find_by(#access #hasher_param, raw: &str) -> #result<#option<Self>> {
                let (pointer, _etag) = #this_index.resolve::<#pointer_name>(backend, cipher, raw).await?;
                let #some(pointer) = pointer else { return #ok(#none) };
                let (entity, _etag) = <Self as ::s3db::Entity>::get(backend, cipher, &pointer.#pointer_field).await?;
                #ok(entity.filter(|entity| #entity_value == #some(raw)))
            }

            async fn #reindex(#access #hasher_param) -> #result<::s3db::ReindexReport> {
                let collection = &<Self as ::s3db::Entity>::COLLECTION;
                #this_index.reindex(backend, cipher, collection, |_name: &str, entity: &Self| {
                    let raw: #option<&str> = #entity_value;
                    raw.map(|raw| (#string::from(raw), #entity_pointer))
                }).await
            }

            async fn #release(&self, #access #hasher_param) -> #result<bool> {
                match #own_value {
                    #some(raw) => #this_index.release_if_held_by(backend, cipher, raw, &#own_pointer).await,
                    #none => #ok(true),
                }
            }

            fn #claim_op(&self #hasher_param) -> #result<#option<::s3db::txn::TxnOp>> {
                match #own_value {
                    #some(raw) => #ok(#some(::s3db::txn::TxnOp::create(#this_index.key(raw)?, &#own_pointer)?)),
                    #none => #ok(#none),
                }
            }
        });
    }

    quote! {
        #[doc = #trait_doc]
        // Nobody uses every method of every index.
        #[allow(dead_code)]
        #vis trait #trait_name: ::s3db::Entity {
            #(#declarations)*
        }

        // Keeps the pointer structs out of the caller's namespace.
        const _: () = {
            #(#pointers)*

            impl #trait_name for #struct_name {
                #(#definitions)*
            }
        };
    }
}

/// Parses `key = "value"` inside an `#[entity(index(...))]` list —
/// `root`/`kind`/`pointer_field` all share this shape.
fn parse_str_value(meta: &syn::meta::ParseNestedMeta) -> syn::Result<String> {
    let value = meta.value()?;
    let lit: syn::LitStr = value.parse()?;
    Ok(lit.value())
}

/// Like [`parse_str_value`], but for keys (`pointer_field = "..."`) whose
/// value must be usable as a Rust field name in generated code — validated
/// here so a bad string produces a clean `syn::Error` pointing at the
/// literal, instead of a `format_ident!`/`Ident::new` panic later.
fn parse_ident_value(meta: &syn::meta::ParseNestedMeta) -> syn::Result<syn::Ident> {
    let value = meta.value()?;
    let lit: syn::LitStr = value.parse()?;
    syn::parse_str::<syn::Ident>(&lit.value())
        .map_err(|_| syn::Error::new_spanned(&lit, format!("{:?} is not a valid identifier", lit.value())))
}

fn is_option_type(ty: &syn::Type) -> bool {
    if let syn::Type::Path(type_path) = ty {
        return type_path.path.segments.last().is_some_and(|seg| seg.ident == "Option");
    }
    false
}

fn to_camel(field_name: &str) -> String {
    field_name
        .split('_')
        .map(|part| {
            let mut chars = part.chars();
            match chars.next() {
                Some(first) => first.to_ascii_uppercase().to_string() + chars.as_str(),
                None => String::new(),
            }
        })
        .collect()
}

fn parse_container_args(input: &DeriveInput) -> syn::Result<ContainerArgs> {
    let mut collection = None;
    let mut suffix = None;
    let mut without_history = false;
    for attr in &input.attrs {
        if !attr.path().is_ident("entity") {
            continue;
        }
        if !matches!(&attr.meta, Meta::List(_)) {
            return Err(syn::Error::new_spanned(
                attr,
                "expected #[entity(collection = \"...\")]",
            ));
        }
        attr.parse_nested_meta(|meta| {
            if meta.path.is_ident("collection") {
                let value = meta.value()?;
                let lit: syn::LitStr = value.parse()?;
                collection = Some(lit.value());
                return Ok(());
            }
            if meta.path.is_ident("suffix") {
                let value = meta.value()?;
                let lit: syn::LitStr = value.parse()?;
                suffix = Some(lit.value());
                return Ok(());
            }
            if meta.path.is_ident("without_history") {
                without_history = true;
                return Ok(());
            }
            Err(meta
                .error("unsupported #[entity(...)] key, expected \"collection\", \"suffix\" or \"without_history\""))
        })?;
    }
    let collection = collection
        .ok_or_else(|| syn::Error::new_spanned(input, "#[derive(Entity)] requires #[entity(collection = \"...\")]"))?;
    Ok(ContainerArgs {
        collection,
        suffix,
        without_history,
    })
}
