use proc_macro2::TokenStream;
use quote::format_ident;
use quote::quote;
use quote::quote_spanned;
use syn::Attribute;
use syn::Error;
use syn::Expr;
use syn::ExprLit;
use syn::FnArg;
use syn::Ident;
use syn::ItemTrait;
use syn::Lit;
use syn::LitStr;
use syn::Meta;
use syn::Result;
use syn::ReturnType;
use syn::TraitItem;
use syn::TraitItemFn;
use syn::Type;
use syn::parse_quote;
use syn::parse2;
use syn::spanned::Spanned as _;
use syn::token::RArrow;

use crate::api::build_operation;
use crate::api::build_service_definition;

pub(crate) fn build(tokens: TokenStream) -> Result<TokenStream> {
    let mut trait_def: ItemTrait = parse2(tokens)?;
    let trait_ident = trait_def.ident.clone();
    let trait_vis = trait_def.vis.clone();
    let client_ident = format_ident!("{trait_ident}Client");

    let mut handler_statements = vec![];
    let mut client_methods = vec![];
    let mut operations = vec![];

    for item in &mut trait_def.items {
        let TraitItem::Fn(method) = item else {
            continue;
        };
        let model = parse_method(method)?;
        method.attrs.retain(|attr| !attr.path().is_ident("subject"));
        method.sig.asyncness = None;
        let response_type = &model.response_type;
        let new_return: Type = parse_quote!(impl ::core::future::Future<Output = #response_type> + Send);
        method.sig.output = ReturnType::Type(RArrow::default(), Box::new(new_return));
        handler_statements.push(build_handler_statement(&model));
        client_methods.push(build_client_method(&client_ident, &model));
        let subject = &model.subject;
        let endpoint = quote!(::framework::api::Endpoint::Nats { subject: #subject });
        operations.push(build_operation(&model.method_ident, &endpoint, model.request_type.as_ref(), response_type));
    }

    trait_def.items.push(TraitItem::Fn(parse_quote! {
        fn service(
            nats_client: ::framework_nats::Client,
            service: ::std::sync::Arc<Self>,
            config: ::framework_nats::service::ServiceConfig,
        ) -> ::framework_nats::service::Service
        where
            Self: Sized + Send + Sync + 'static,
        {
            use std::sync::Arc;

            use framework::context;
            use framework_nats::service::Service;

            let mut nats_service = Service::__new(Self::service_definition, nats_client, config);
            #(#handler_statements)*
            nats_service
        }
    }));

    trait_def.items.push(build_service_definition(&trait_ident, &operations));

    Ok(quote! {
        #trait_def

        #trait_vis struct #client_ident {
            client: ::framework_nats::service::ServiceClient,
        }

        impl #client_ident {
            #trait_vis fn new(client: ::framework_nats::Client) -> #client_ident {
                #client_ident { client: ::framework_nats::service::ServiceClient::__new(client) }
            }
        }

        impl #trait_ident for #client_ident {
            #(#client_methods)*
        }
    })
}

struct MethodModel {
    method_ident: Ident,
    subject: LitStr,
    request_type: Option<Type>,
    response_type: Type,
}

fn parse_method(method: &TraitItemFn) -> Result<MethodModel> {
    let method_ident = method.sig.ident.clone();

    if method.sig.asyncness.is_none() {
        return Err(Error::new_spanned(method, "method must be `async fn`"));
    }

    if method_ident == "service" || method_ident == "service_definition" {
        return Err(Error::new_spanned(method, format!("method name `{method_ident}` is reserved by #[nats_api]")));
    }

    let mut subject = None;
    for attr in &method.attrs {
        if attr.path().is_ident("subject") {
            subject = Some(parse_subject(attr)?);
        }
    }
    let subject = subject.ok_or_else(|| Error::new_spanned(method, r#"missing #[subject = "..."] attribute"#))?;

    let mut inputs = method.sig.inputs.iter();
    let first = inputs.next().ok_or_else(|| Error::new_spanned(method, "method must take &self"))?;
    if !matches!(first, FnArg::Receiver(_)) {
        return Err(Error::new_spanned(method, "method must take &self as first argument"));
    }

    let request_type = if let Some(request_arg) = inputs.next() {
        let FnArg::Typed(pat_type) = request_arg else {
            return Err(Error::new_spanned(method, "request parameter must be typed"));
        };
        if inputs.next().is_some() {
            return Err(Error::new_spanned(method, "method must take at most one request parameter"));
        }
        Some((*pat_type.ty).clone())
    } else {
        None
    };

    let ReturnType::Type(_, return_type) = &method.sig.output else {
        return Err(Error::new_spanned(method, "method must return `Result<..., Exception>`"));
    };
    let response_type = (**return_type).clone();

    Ok(MethodModel { method_ident, subject, request_type, response_type })
}

fn parse_subject(attr: &Attribute) -> Result<LitStr> {
    match &attr.meta {
        Meta::NameValue(name_value) => {
            if let Expr::Lit(ExprLit { lit: Lit::Str(subject), .. }) = &name_value.value {
                Ok(subject.clone())
            } else {
                Err(Error::new_spanned(attr, r#"expected #[subject = "..."]"#))
            }
        }
        Meta::List(_) => attr.parse_args::<LitStr>(),
        Meta::Path(_) => Err(Error::new_spanned(attr, r#"expected #[subject = "..."]"#)),
    }
}

fn build_handler_statement(model: &MethodModel) -> TokenStream {
    let method_ident = &model.method_ident;
    let subject = &model.subject;
    let fn_format = format!("{{}}::{method_ident}");

    let handler = if let Some(request_type) = &model.request_type {
        // spanned to request type, so missing Validator impl is reported on the trait method
        let validate = quote_spanned! {request_type.span()=> framework::validate::Validator::validate(&request)};
        quote! {
            move |request: #request_type| {
                let svc = Arc::clone(&svc);
                async move {
                    context!(fn = fn_name);
                    #validate?;
                    svc.#method_ident(request).await
                }
            }
        }
    } else {
        quote! {
            move |(): ()| {
                let svc = Arc::clone(&svc);
                async move {
                    context!(fn = fn_name);
                    svc.#method_ident().await
                }
            }
        }
    };

    quote! {
        let svc = Arc::clone(&service);
        let fn_name: &'static str = format!(#fn_format, std::any::type_name::<Self>()).leak();
        nats_service.__add_handler(#subject, #handler);
    }
}

fn build_client_method(client_ident: &Ident, model: &MethodModel) -> TokenStream {
    let method_ident = &model.method_ident;
    let response_type = &model.response_type;
    let subject = &model.subject;
    let fn_suffix = format!("::{client_ident}::{method_ident}");

    if let Some(request_type) = &model.request_type {
        quote! {
            async fn #method_ident(&self, request: #request_type) -> #response_type {
                ::framework::log!(concat!("call nats api, fn=", module_path!(), #fn_suffix));
                self.client.__request(#subject, &request).await
            }
        }
    } else {
        quote! {
            async fn #method_ident(&self) -> #response_type {
                ::framework::log!(concat!("call nats api, fn=", module_path!(), #fn_suffix));
                self.client.__request(#subject, &()).await
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use quote::quote;

    use super::build;

    #[test]
    fn build_nats_api() {
        let source = quote! {
            #[nats_api]
            pub trait UserService {
                #[subject = "api.user.get_user_by_id"]
                async fn get_user_by_id(&self, request: GetUserRequest) -> Result<GetUserResponse, Exception>;

                #[subject = "api.user.create_user"]
                async fn create_user(&self, request: CreateUserRequest) -> Result<CreateUserResponse, Exception>;
            }
        };

        let output = build(source).unwrap();

        assert_eq!(
            output.to_string(),
            quote! {
                #[nats_api]
                pub trait UserService {
                    fn get_user_by_id(&self, request: GetUserRequest) -> impl ::core::future::Future<Output = Result<GetUserResponse, Exception> > + Send;
                    fn create_user(&self, request: CreateUserRequest) -> impl ::core::future::Future<Output = Result<CreateUserResponse, Exception> > + Send;

                    fn service(
                        nats_client: ::framework_nats::Client,
                        service: ::std::sync::Arc<Self>,
                        config: ::framework_nats::service::ServiceConfig,
                    ) -> ::framework_nats::service::Service
                    where
                        Self: Sized + Send + Sync + 'static,
                    {
                        use std::sync::Arc;

                        use framework::context;
                        use framework_nats::service::Service;

                        let mut nats_service = Service::__new(Self::service_definition, nats_client, config);
                        let svc = Arc::clone(&service);
                        let fn_name: &'static str = format!("{}::get_user_by_id", std::any::type_name::<Self>()).leak();
                        nats_service.__add_handler("api.user.get_user_by_id", move |request: GetUserRequest| {
                            let svc = Arc::clone(&svc);
                            async move {
                                context!(fn = fn_name);
                                framework::validate::Validator::validate(&request)?;
                                svc.get_user_by_id(request).await
                            }
                        });
                        let svc = Arc::clone(&service);
                        let fn_name: &'static str = format!("{}::create_user", std::any::type_name::<Self>()).leak();
                        nats_service.__add_handler("api.user.create_user", move |request: CreateUserRequest| {
                            let svc = Arc::clone(&svc);
                            async move {
                                context!(fn = fn_name);
                                framework::validate::Validator::validate(&request)?;
                                svc.create_user(request).await
                            }
                        });
                        nats_service
                    }

                    fn service_definition(registry: &mut ::framework::api::TypeRegistry) -> ::framework::api::ServiceDefinition
                    where
                        Self: Sized,
                    {
                        ::framework::api::ServiceDefinition {
                            name: "UserService",
                            operations: vec![
                                ::framework::api::OperationDefinition {
                                    name: "get_user_by_id",
                                    endpoint: ::framework::api::Endpoint::Nats { subject: "api.user.get_user_by_id" },
                                    request: Some(<GetUserRequest as ::framework::api::ApiType>::type_ref(registry)),
                                    response: <Result<GetUserResponse, Exception> as ::framework::api::ApiResponse>::type_ref(registry),
                                },
                                ::framework::api::OperationDefinition {
                                    name: "create_user",
                                    endpoint: ::framework::api::Endpoint::Nats { subject: "api.user.create_user" },
                                    request: Some(<CreateUserRequest as ::framework::api::ApiType>::type_ref(registry)),
                                    response: <Result<CreateUserResponse, Exception> as ::framework::api::ApiResponse>::type_ref(registry),
                                }
                            ]
                        }
                    }
                }

                pub struct UserServiceClient {
                    client: ::framework_nats::service::ServiceClient,
                }

                impl UserServiceClient {
                    pub fn new(client: ::framework_nats::Client) -> UserServiceClient {
                        UserServiceClient { client: ::framework_nats::service::ServiceClient::__new(client) }
                    }
                }

                impl UserService for UserServiceClient {
                    async fn get_user_by_id(&self, request: GetUserRequest) -> Result<GetUserResponse, Exception> {
                        ::framework::log!(concat!("call nats api, fn=", module_path!(), "::UserServiceClient::get_user_by_id"));
                        self.client.__request("api.user.get_user_by_id", &request).await
                    }
                    async fn create_user(&self, request: CreateUserRequest) -> Result<CreateUserResponse, Exception> {
                        ::framework::log!(concat!("call nats api, fn=", module_path!(), "::UserServiceClient::create_user"));
                        self.client.__request("api.user.create_user", &request).await
                    }
                }
            }
            .to_string()
        );
    }

    #[test]
    fn build_nats_api_with_optional() {
        let source = quote! {
            #[nats_api]
            pub trait UserService {
                #[subject = "api.user.get_all_users"]
                async fn get_all_users(&self) -> Result<GetAllUsersResponse, Exception>;

                #[subject("api.user.delete_user")]
                async fn delete_user(&self, request: DeleteUserRequest) -> Result<(), Exception>;
            }
        };

        let output = build(source).unwrap();

        assert_eq!(
            output.to_string(),
            quote! {
                #[nats_api]
                pub trait UserService {
                    fn get_all_users(&self) -> impl ::core::future::Future<Output = Result<GetAllUsersResponse, Exception> > + Send;
                    fn delete_user(&self, request: DeleteUserRequest) -> impl ::core::future::Future<Output = Result<(), Exception> > + Send;

                    fn service(
                        nats_client: ::framework_nats::Client,
                        service: ::std::sync::Arc<Self>,
                        config: ::framework_nats::service::ServiceConfig,
                    ) -> ::framework_nats::service::Service
                    where
                        Self: Sized + Send + Sync + 'static,
                    {
                        use std::sync::Arc;

                        use framework::context;
                        use framework_nats::service::Service;

                        let mut nats_service = Service::__new(Self::service_definition, nats_client, config);
                        let svc = Arc::clone(&service);
                        let fn_name: &'static str = format!("{}::get_all_users", std::any::type_name::<Self>()).leak();
                        nats_service.__add_handler("api.user.get_all_users", move |(): ()| {
                            let svc = Arc::clone(&svc);
                            async move {
                                context!(fn = fn_name);
                                svc.get_all_users().await
                            }
                        });
                        let svc = Arc::clone(&service);
                        let fn_name: &'static str = format!("{}::delete_user", std::any::type_name::<Self>()).leak();
                        nats_service.__add_handler("api.user.delete_user", move |request: DeleteUserRequest| {
                            let svc = Arc::clone(&svc);
                            async move {
                                context!(fn = fn_name);
                                framework::validate::Validator::validate(&request)?;
                                svc.delete_user(request).await
                            }
                        });
                        nats_service
                    }

                    fn service_definition(registry: &mut ::framework::api::TypeRegistry) -> ::framework::api::ServiceDefinition
                    where
                        Self: Sized,
                    {
                        ::framework::api::ServiceDefinition {
                            name: "UserService",
                            operations: vec![
                                ::framework::api::OperationDefinition {
                                    name: "get_all_users",
                                    endpoint: ::framework::api::Endpoint::Nats { subject: "api.user.get_all_users" },
                                    request: None,
                                    response: <Result<GetAllUsersResponse, Exception> as ::framework::api::ApiResponse>::type_ref(registry),
                                },
                                ::framework::api::OperationDefinition {
                                    name: "delete_user",
                                    endpoint: ::framework::api::Endpoint::Nats { subject: "api.user.delete_user" },
                                    request: Some(<DeleteUserRequest as ::framework::api::ApiType>::type_ref(registry)),
                                    response: <Result<(), Exception> as ::framework::api::ApiResponse>::type_ref(registry),
                                }
                            ]
                        }
                    }
                }

                pub struct UserServiceClient {
                    client: ::framework_nats::service::ServiceClient,
                }

                impl UserServiceClient {
                    pub fn new(client: ::framework_nats::Client) -> UserServiceClient {
                        UserServiceClient { client: ::framework_nats::service::ServiceClient::__new(client) }
                    }
                }

                impl UserService for UserServiceClient {
                    async fn get_all_users(&self) -> Result<GetAllUsersResponse, Exception> {
                        ::framework::log!(concat!("call nats api, fn=", module_path!(), "::UserServiceClient::get_all_users"));
                        self.client.__request("api.user.get_all_users", &()).await
                    }
                    async fn delete_user(&self, request: DeleteUserRequest) -> Result<(), Exception> {
                        ::framework::log!(concat!("call nats api, fn=", module_path!(), "::UserServiceClient::delete_user"));
                        self.client.__request("api.user.delete_user", &request).await
                    }
                }
            }
            .to_string()
        );
    }

    #[test]
    fn build_nats_api_without_subject() {
        let source = quote! {
            pub trait UserService {
                async fn get_user_by_id(&self, request: GetUserRequest) -> Result<GetUserResponse, Exception>;
            }
        };

        let error = build(source).unwrap_err();
        assert_eq!(error.to_string(), r#"missing #[subject = "..."] attribute"#);
    }

    #[test]
    fn build_nats_api_with_reserved_method_name() {
        let source = quote! {
            pub trait UserService {
                #[subject = "api.user.service"]
                async fn service(&self) -> Result<(), Exception>;
            }
        };

        let error = build(source).unwrap_err();
        assert_eq!(error.to_string(), "method name `service` is reserved by #[nats_api]");
    }
}
