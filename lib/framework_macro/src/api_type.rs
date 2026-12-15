use proc_macro2::TokenStream;
use quote::quote;
use quote::quote_spanned;
use syn::Attribute;
use syn::Data;
use syn::DataEnum;
use syn::DataStruct;
use syn::DeriveInput;
use syn::Error;
use syn::Expr;
use syn::ExprLit;
use syn::Fields;
use syn::FieldsNamed;
use syn::Ident;
use syn::Lit;
use syn::Meta;
use syn::Result;
use syn::Token;
use syn::parse2;
use syn::punctuated::Punctuated;
use syn::spanned::Spanned as _;

use crate::validate;

pub(crate) fn build(tokens: TokenStream) -> Result<TokenStream> {
    let ast: DeriveInput = parse2(tokens)?;
    if !ast.generics.params.is_empty() {
        return Err(Error::new_spanned(&ast.generics, "generic type is not supported by #[derive(ApiType)]"));
    }
    for attr in &ast.attrs {
        parse_serde_attr(attr, &["rename_all", "tag", "untagged", "transparent"])?;
    }

    let definition = match &ast.data {
        Data::Struct(DataStruct { fields: Fields::Named(fields), .. }) => build_struct(&ast.ident, fields)?,
        Data::Enum(data) => build_enum(&ast.ident, data)?,
        _ => {
            return Err(Error::new_spanned(
                &ast.ident,
                "derive target must be struct with named fields or enum of unit variants",
            ));
        }
    };

    let ident = &ast.ident;
    let name = ident.to_string();
    Ok(quote! {
        impl framework::api::ApiType for #ident {
            fn type_ref(registry: &mut framework::api::TypeRegistry) -> framework::api::TypeRef {
                if registry.reserve(#name, ::core::any::type_name::<Self>()) {
                    let definition = #definition;
                    registry.define(definition);
                }
                framework::api::TypeRef::Ref { name: #name }
            }
        }
    })
}

#[derive(Default)]
struct SerdeAttr {
    rename: Option<String>,
    skip: bool,
}

// the definition describes the wire format, so serde attributes which change it are either applied or rejected
fn parse_serde_attr(attr: &Attribute, unsupported: &[&str]) -> Result<SerdeAttr> {
    let mut serde = SerdeAttr::default();
    if !attr.path().is_ident("serde") {
        return Ok(serde);
    }
    for meta in attr.parse_args_with(Punctuated::<Meta, Token![,]>::parse_terminated)? {
        let path = meta.path();
        if let Some(key) = unsupported.iter().find(|key| path.is_ident(key)) {
            return Err(Error::new_spanned(&meta, format!("#[serde({key})] is not supported by #[derive(ApiType)]")));
        }
        if path.is_ident("skip") {
            serde.skip = true;
        } else if path.is_ident("rename") {
            let Meta::NameValue(name_value) = &meta else {
                return Err(Error::new_spanned(&meta, r#"expected #[serde(rename = "...")]"#));
            };
            let Expr::Lit(ExprLit { lit: Lit::Str(name), .. }) = &name_value.value else {
                return Err(Error::new_spanned(&meta, r#"expected #[serde(rename = "...")]"#));
            };
            serde.rename = Some(name.value());
        }
    }
    Ok(serde)
}

fn parse_serde_attrs(attrs: &[Attribute], unsupported: &[&str]) -> Result<SerdeAttr> {
    let mut serde = SerdeAttr::default();
    for attr in attrs {
        let parsed = parse_serde_attr(attr, unsupported)?;
        serde.skip |= parsed.skip;
        serde.rename = parsed.rename.or(serde.rename);
    }
    Ok(serde)
}

fn build_struct(ident: &Ident, fields: &FieldsNamed) -> Result<TokenStream> {
    let name = ident.to_string();
    let mut field_definitions = vec![];
    for field in &fields.named {
        let serde = parse_serde_attrs(&field.attrs, &["flatten", "skip_serializing", "skip_deserializing", "with"])?;
        if serde.skip {
            continue;
        }
        let field_ident = field.ident.as_ref().expect("field must be named");
        let field_name = serde.rename.unwrap_or_else(|| field_ident.to_string());
        let ty = &field.ty;
        // spanned to field type, so missing ApiType impl is reported on the field
        let type_ref = quote_spanned! {ty.span()=> <#ty as framework::api::ApiType>::type_ref(registry)};
        let constraints = build_constraints(&validate::parse_field_attrs(field)?)?;
        field_definitions.push(quote! {
            framework::api::FieldDefinition { name: #field_name, r#type: #type_ref, constraints: #constraints }
        });
    }
    Ok(quote!(framework::api::TypeDefinition::Struct { name: #name, fields: vec![#(#field_definitions),*] }))
}

fn build_constraints(attrs: &validate::FieldAttrs<'_>) -> Result<TokenStream> {
    let mut constraints = vec![];
    if attrs.not_blank.is_some() {
        constraints.push(quote!(not_blank: true));
    }
    if let Some(attr) = attrs.range {
        let bounds = validate::parse_bounds(attr, false)?;
        constraints.extend(bounds.min.map(|min| quote!(min: Some(#min))));
        constraints.extend(bounds.max.map(|max| quote!(max: Some(#max))));
    }
    if let Some(attr) = attrs.length {
        let bounds = validate::parse_bounds(attr, true)?;
        constraints.extend(bounds.min.map(|min| quote!(min_length: Some(#min))));
        constraints.extend(bounds.max.map(|max| quote!(max_length: Some(#max))));
    }
    if constraints.is_empty() {
        Ok(quote!(framework::api::Constraints::default()))
    } else {
        Ok(quote!(framework::api::Constraints { #(#constraints,)* ..framework::api::Constraints::default() }))
    }
}

fn build_enum(ident: &Ident, data: &DataEnum) -> Result<TokenStream> {
    let name = ident.to_string();
    let mut values = vec![];
    for variant in &data.variants {
        if !matches!(variant.fields, Fields::Unit) {
            return Err(Error::new_spanned(variant, "enum variant must not have fields"));
        }
        let serde = parse_serde_attrs(&variant.attrs, &["skip_serializing", "skip_deserializing", "other"])?;
        if serde.skip {
            continue;
        }
        values.push(serde.rename.unwrap_or_else(|| variant.ident.to_string()));
    }
    Ok(quote!(framework::api::TypeDefinition::Enum { name: #name, values: vec![#(#values),*] }))
}

#[cfg(test)]
mod tests {
    use quote::quote;
    use syn::Result;

    use super::build;

    #[test]
    fn api_type_struct() -> Result<()> {
        let source = quote! {
            #[derive(ApiType)]
            #[serde(deny_unknown_fields)]
            struct CreateUserRequest {
                #[not_blank]
                #[length(max = 50)]
                name: String,
                #[range(min = -1, max = 10)]
                rating: Option<i32>,
                #[serde(rename = "userTags", default)]
                tags: Vec<String>,
                #[validate]
                child: Child,
                #[serde(skip)]
                internal: bool,
            }
        };

        let output = build(source)?;

        assert_eq!(
            output.to_string(),
            quote! {
                impl framework::api::ApiType for CreateUserRequest {
                    fn type_ref(registry: &mut framework::api::TypeRegistry) -> framework::api::TypeRef {
                        if registry.reserve("CreateUserRequest", ::core::any::type_name::<Self>()) {
                            let definition = framework::api::TypeDefinition::Struct {
                                name: "CreateUserRequest",
                                fields: vec![
                                    framework::api::FieldDefinition {
                                        name: "name",
                                        r#type: <String as framework::api::ApiType>::type_ref(registry),
                                        constraints: framework::api::Constraints {
                                            not_blank: true,
                                            max_length: Some(50),
                                            ..framework::api::Constraints::default()
                                        }
                                    },
                                    framework::api::FieldDefinition {
                                        name: "rating",
                                        r#type: <Option<i32> as framework::api::ApiType>::type_ref(registry),
                                        constraints: framework::api::Constraints {
                                            min: Some(-1),
                                            max: Some(10),
                                            ..framework::api::Constraints::default()
                                        }
                                    },
                                    framework::api::FieldDefinition {
                                        name: "userTags",
                                        r#type: <Vec<String> as framework::api::ApiType>::type_ref(registry),
                                        constraints: framework::api::Constraints::default()
                                    },
                                    framework::api::FieldDefinition {
                                        name: "child",
                                        r#type: <Child as framework::api::ApiType>::type_ref(registry),
                                        constraints: framework::api::Constraints::default()
                                    }
                                ]
                            };
                            registry.define(definition);
                        }
                        framework::api::TypeRef::Ref { name: "CreateUserRequest" }
                    }
                }
            }
            .to_string()
        );
        Ok(())
    }

    #[test]
    fn api_type_enum() -> Result<()> {
        let source = quote! {
            #[derive(ApiType)]
            enum Status {
                #[serde(rename = "ACTIVE")]
                Active,
                Inactive,
            }
        };

        let output = build(source)?;

        assert_eq!(
            output.to_string(),
            quote! {
                impl framework::api::ApiType for Status {
                    fn type_ref(registry: &mut framework::api::TypeRegistry) -> framework::api::TypeRef {
                        if registry.reserve("Status", ::core::any::type_name::<Self>()) {
                            let definition = framework::api::TypeDefinition::Enum {
                                name: "Status",
                                values: vec!["ACTIVE", "Inactive"]
                            };
                            registry.define(definition);
                        }
                        framework::api::TypeRef::Ref { name: "Status" }
                    }
                }
            }
            .to_string()
        );
        Ok(())
    }

    #[test]
    fn invalid_types() {
        let cases = [
            (
                quote!(
                    struct Page<T> {
                        items: Vec<T>,
                    }
                ),
                "generic type is not supported",
            ),
            (
                quote!(
                    struct Pair(i32, i32);
                ),
                "derive target must be struct with named fields",
            ),
            (
                quote!(
                    enum Shape {
                        Circle { radius: i32 },
                    }
                ),
                "enum variant must not have fields",
            ),
            (
                quote!(
                    #[serde(rename_all = "camelCase")]
                    struct Bean {
                        a: i32,
                    }
                ),
                "#[serde(rename_all)] is not supported",
            ),
            (
                quote!(
                    struct Bean {
                        #[serde(flatten)]
                        a: Child,
                    }
                ),
                "#[serde(flatten)] is not supported",
            ),
            (
                quote!(
                    struct Bean {
                        #[serde(rename(serialize = "b"))]
                        a: i32,
                    }
                ),
                "expected #[serde(rename = ",
            ),
            (
                quote!(
                    struct Bean {
                        #[range(mni = 1)]
                        a: i32,
                    }
                ),
                "unknown key, expected `min` or `max`",
            ),
        ];
        for (source, expected) in cases {
            let error = build(source.clone()).expect_err("must fail");
            assert!(error.to_string().starts_with(expected), "source={source}, error={error}");
        }
    }
}
