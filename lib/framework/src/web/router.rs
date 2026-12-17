use std::any::type_name_of_val;
use std::cmp::Reverse;
use std::collections::HashMap;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::Arc;

use http::Method;

use crate::api::ApiDefinition;
use crate::api::ServiceDefinitionFn;
use crate::exception::Exception;
use crate::web::file;
use crate::web::request::Request;
use crate::web::response::Response;

type HandlerFuture<'a> = Pin<Box<dyn Future<Output = Result<Response, Exception>> + Send + 'a>>;

trait Handler: Send + Sync {
    fn call(&self, request: Request) -> HandlerFuture<'_>;
}

struct Bound<S, F> {
    state: S,
    handler: F,
}

impl<S, F> Handler for Bound<S, F>
where
    S: Send + Sync,
    F: Fn(&S, Request) -> HandlerFuture<'_> + Send + Sync,
{
    fn call(&self, request: Request) -> HandlerFuture<'_> {
        (self.handler)(&self.state, request)
    }
}

fn bind<S, F>(state: S, handler: F) -> Box<dyn Handler>
where
    S: Send + Sync + 'static,
    F: Fn(&S, Request) -> HandlerFuture<'_> + Send + Sync + 'static,
{
    Box::new(Bound { state, handler })
}

// Each borrow lifetime has its own future type. A single Fut bound would require an owned future.
#[doc(hidden)]
pub trait Controller<'a, S>: Send + Sync + 'static {
    fn call(&self, state: &'a S, request: Request) -> HandlerFuture<'a>;
}

impl<'a, S: 'a, F, Fut> Controller<'a, S> for F
where
    F: Fn(&'a S, Request) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<Response, Exception>> + Send + 'a,
{
    fn call(&self, state: &'a S, request: Request) -> HandlerFuture<'a> {
        Box::pin(self(state, request))
    }
}

#[doc(hidden)]
pub trait Interceptor<'a, S>: Send + Sync + 'static {
    fn intercept(&self, state: &'a S, request: Request, next: Next<'a>) -> HandlerFuture<'a>;
}

impl<'a, S: 'a, F, Fut> Interceptor<'a, S> for F
where
    F: Fn(&'a S, Request, Next<'a>) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<Response, Exception>> + Send + 'a,
{
    fn intercept(&self, state: &'a S, request: Request, next: Next<'a>) -> HandlerFuture<'a> {
        Box::pin(self(state, request, next))
    }
}

/// Rest of the chain passed to an interceptor, the following interceptors then the handler.
pub struct Next<'a> {
    handler: &'a dyn Handler,
}

impl<'a> Next<'a> {
    // lint: expect(unused_pub) api for other workspaces
    pub fn run(self, request: Request) -> impl Future<Output = Result<Response, Exception>> + Send + 'a {
        self.handler.call(request)
    }
}

pub(crate) struct Route {
    pub(crate) name: &'static str,
    handler: Box<dyn Handler>,
}

impl Route {
    pub(crate) fn call(&self, request: Request) -> HandlerFuture<'_> {
        self.handler.call(request)
    }
}

pub(crate) enum Matched<'a> {
    Found(&'static str, &'a Route),
    NotFound,
    MethodNotAllowed,
}

#[derive(Default)]
pub(crate) struct Routes {
    exact: HashMap<&'static str, Vec<(Method, Route)>>,
    // longest prefix first
    prefixes: Vec<(&'static str, Vec<(Method, Route)>)>,
}

impl Routes {
    pub(crate) fn find(&self, method: &Method, path: &str) -> Matched<'_> {
        let matched = self
            .exact
            .get_key_value(path)
            .map(|(path, routes)| (*path, routes))
            .or_else(|| self.prefixes.iter().find(|(prefix, _)| path.starts_with(prefix)).map(|(p, r)| (*p, r)));
        let Some((matched_path, routes)) = matched else {
            return Matched::NotFound;
        };
        let route = routes.iter().find(|(m, _)| m == method).or_else(|| {
            // HEAD falls back to GET, the server drops the body and keeps content-length
            (method == Method::HEAD).then(|| routes.iter().find(|(m, _)| m == Method::GET)).flatten()
        });
        match route {
            Some((_, route)) => Matched::Found(matched_path, route),
            None => Matched::MethodNotAllowed,
        }
    }

    pub(crate) fn has_prefix_route(&self, prefix: &str) -> bool {
        self.exact.keys().chain(self.prefixes.iter().map(|(p, _)| p)).any(|path| path.starts_with(prefix))
    }

    fn add(&mut self, method: Method, path: &'static str, route: Route) {
        assert!(path.starts_with('/'), "path must start with '/', path={path}");
        let routes = self.exact.entry(path).or_default();
        assert!(!routes.iter().any(|(m, _)| *m == method), "duplicate route, method={method}, path={path}");
        routes.push((method, route));
    }

    fn add_prefix(&mut self, method: Method, prefix: &'static str, route: Route) {
        assert!(
            prefix.starts_with('/') && prefix.ends_with('/'),
            "prefix must start and end with '/', prefix={prefix}"
        );
        if let Some((_, routes)) = self.prefixes.iter_mut().find(|(p, _)| *p == prefix) {
            assert!(!routes.iter().any(|(m, _)| *m == method), "duplicate route, method={method}, prefix={prefix}");
            routes.push((method, route));
        } else {
            self.prefixes.push((prefix, vec![(method, route)]));
            self.prefixes.sort_by_key(|(p, _)| Reverse(p.len()));
        }
    }
}

/// Static path router, state is bound to handlers by `state`.
#[derive(Default)]
pub struct Router {
    pub(crate) routes: Routes,
    // `#[api]` services routed here, added to the api definition by `api`
    services: Vec<ServiceDefinitionFn>,
}

impl Router {
    pub fn new() -> Router {
        Router::default()
    }

    /// Handlers registered on the returned router borrow `&S` as first argument,
    /// one state per router, `merge` it with other routers.
    #[must_use]
    pub fn state<S>(state: Arc<S>) -> StateRouter<S>
    where
        S: Send + Sync + 'static,
    {
        StateRouter { state, routes: Vec::new(), interceptors: Vec::new(), services: Vec::new() }
    }

    /// Serves files under `root` for GET / HEAD requests whose path starts with `prefix`,
    /// `prefix` must start and end with `/`, a path ending with `/` serves `index.html`.
    #[must_use]
    pub fn dir(mut self, prefix: &'static str, root: impl Into<PathBuf>) -> Router {
        let handler = bind(root.into(), move |root, request| Box::pin(file::serve_dir(prefix, root, request)));
        self.routes.add_prefix(Method::GET, prefix, Route { name: "framework::web::file::serve_dir", handler });
        self
    }

    /// Serves one file for GET / HEAD requests on `path`.
    #[must_use]
    pub fn file(mut self, path: &'static str, file: impl Into<PathBuf>) -> Router {
        let handler = bind(file.into(), |file, request| Box::pin(file::serve_file(file, request)));
        self.routes.add(Method::GET, path, Route { name: "framework::web::file::serve_file", handler });
        self
    }

    /// Takes routes of another router, panics on duplicate routes.
    #[must_use]
    pub fn merge(mut self, other: impl Into<Router>) -> Router {
        let other = other.into();
        self.services.extend(other.services);
        for (path, routes) in other.routes.exact {
            for (method, route) in routes {
                self.routes.add(method, path, route);
            }
        }
        for (prefix, routes) in other.routes.prefixes {
            for (method, route) in routes {
                self.routes.add_prefix(method, prefix, route);
            }
        }
        self
    }

    /// The `#[api]` services routed here, added by `System::add_api`.
    // lint: expect(unused_pub) api for other workspaces
    pub fn api(&self) -> impl FnOnce(&mut ApiDefinition) + 'static {
        let services = self.services.clone();
        move |api| {
            for service in services {
                api.add_service(service);
            }
        }
    }
}

/// Registers handlers sharing one state, see `Router::state`.
pub struct StateRouter<S> {
    state: Arc<S>,
    routes: Vec<StateRoute>,
    interceptors: Vec<Arc<dyn for<'a> Interceptor<'a, S>>>,
    services: Vec<ServiceDefinitionFn>,
}

struct StateRoute {
    method: Method,
    path: &'static str,
    prefix: bool,
    route: Route,
}

/// Wrap routes here so interceptors apply regardless of registration order.
impl<S: Send + Sync + 'static> From<StateRouter<S>> for Router {
    fn from(router: StateRouter<S>) -> Router {
        let mut routes = Routes::default();
        for StateRoute { method, path, prefix, mut route } in router.routes {
            for interceptor in router.interceptors.iter().rev() {
                let interceptor = Arc::clone(interceptor);
                let state = Arc::clone(&router.state);
                route.handler = bind((state, route.handler), move |(state, inner), request| {
                    interceptor.intercept(state, request, Next { handler: inner.as_ref() })
                });
            }
            if prefix {
                routes.add_prefix(method, path, route);
            } else {
                routes.add(method, path, route);
            }
        }
        Router { routes, services: router.services }
    }
}

impl<S> StateRouter<S>
where
    S: Send + Sync + 'static,
{
    /// Wraps all handlers registered on this router, before or after this call, in registration order:
    /// `async fn(&S, Request, Next<'_>) -> Result<Response, Exception>`, calling `next.run(request)` to proceed.
    #[must_use]
    // lint: expect(unused_pub) api for other workspaces
    pub fn intercept(mut self, interceptor: impl for<'a> Interceptor<'a, S>) -> StateRouter<S> {
        self.interceptors.push(Arc::new(interceptor));
        self
    }

    /// Registers an `async fn(&S, Request) -> Result<Response, Exception>` for an exact path.
    #[must_use]
    pub fn route(self, method: Method, path: &'static str, handler: impl for<'a> Controller<'a, S>) -> StateRouter<S> {
        let name = type_name_of_val(&handler);
        self.__route(method, path, name, handler)
    }

    // used by #[api], marks the service as routed
    #[doc(hidden)]
    #[must_use]
    pub fn __service(mut self, definition: ServiceDefinitionFn) -> StateRouter<S> {
        self.services.push(definition);
        self
    }

    // used by #[api], the handler is a closure, its type name is not meaningful as `fn` context
    #[doc(hidden)]
    #[must_use]
    pub fn __route(
        mut self,
        method: Method,
        path: &'static str,
        name: &'static str,
        handler: impl for<'a> Controller<'a, S>,
    ) -> StateRouter<S> {
        let handler = bind(Arc::clone(&self.state), move |state, request| handler.call(state, request));
        self.routes.push(StateRoute { method, path, prefix: false, route: Route { name, handler } });
        self
    }

    /// Routes requests whose path starts with `prefix`, for paths with a variable tail, e.g. `/event/{app}`,
    /// `prefix` must start and end with `/`, the handler reads the tail from `request.path()`.
    #[must_use]
    // lint: expect(unused_pub) api for other workspaces
    pub fn prefix(
        mut self,
        method: Method,
        prefix: &'static str,
        handler: impl for<'a> Controller<'a, S>,
    ) -> StateRouter<S> {
        let name = type_name_of_val(&handler);
        let handler = bind(Arc::clone(&self.state), move |state, request| handler.call(state, request));
        self.routes.push(StateRoute { method, path: prefix, prefix: true, route: Route { name, handler } });
        self
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn hello(_state: &(), _request: Request) -> Result<Response, Exception> {
        Ok(Response::text("hello"))
    }

    fn matched(routes: &Routes, method: &Method, path: &str) -> Option<&'static str> {
        match routes.find(method, path) {
            Matched::Found(path, _) => Some(path),
            Matched::NotFound | Matched::MethodNotAllowed => None,
        }
    }

    #[test]
    fn find() {
        let router: Router =
            Router::new().dir("/static/", "static").dir("/static/js/", "js").file("/favicon.ico", "favicon.ico").merge(
                Router::state(Arc::new(()))
                    .route(Method::GET, "/hello", hello)
                    .route(Method::POST, "/hello", hello)
                    .prefix(Method::POST, "/event/", hello),
            );
        let routes = &router.routes;

        assert_eq!(matched(routes, &Method::GET, "/hello"), Some("/hello"));
        assert_eq!(matched(routes, &Method::HEAD, "/hello"), Some("/hello"));
        assert_eq!(matched(routes, &Method::GET, "/static/js/app.js"), Some("/static/js/"));
        assert_eq!(matched(routes, &Method::GET, "/static/index.html"), Some("/static/"));
        assert_eq!(matched(routes, &Method::HEAD, "/favicon.ico"), Some("/favicon.ico"));
        assert!(matches!(routes.find(&Method::GET, "/unknown"), Matched::NotFound));
        assert!(matches!(routes.find(&Method::GET, "/static"), Matched::NotFound));

        assert!(matches!(routes.find(&Method::PUT, "/hello"), Matched::MethodNotAllowed));
        assert!(matches!(routes.find(&Method::POST, "/static/a.js"), Matched::MethodNotAllowed));

        assert_eq!(matched(routes, &Method::POST, "/event/app"), Some("/event/"));
        assert!(matches!(routes.find(&Method::GET, "/event/app"), Matched::MethodNotAllowed));
    }

    #[test]
    fn handler_name() {
        let router: Router = Router::state(Arc::new(())).route(Method::GET, "/hello", hello).into();
        let Matched::Found(_, route) = router.routes.find(&Method::GET, "/hello") else {
            panic!("expected route");
        };
        assert_eq!(route.name, "framework::web::router::tests::hello");
    }

    #[test]
    #[should_panic(expected = "duplicate route")]
    fn duplicate() {
        let _router: Router =
            Router::state(Arc::new(())).route(Method::GET, "/hello", hello).route(Method::GET, "/hello", hello).into();
    }

    #[test]
    #[should_panic(expected = "duplicate route")]
    fn merge_duplicate() {
        let _router = Router::new()
            .merge(Router::state(Arc::new(())).route(Method::GET, "/hello", hello))
            .merge(Router::state(Arc::new(())).route(Method::GET, "/hello", hello));
    }
}
