use std::ffi::CStr;
use std::io::Error;
use std::mem;
use std::panic;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;

use tokio::net::TcpListener;
use tokio::signal;
use tokio::sync::mpsc;
use tokio_util::task::TaskTracker;

use crate::api::ApiDefinition;
use crate::appender::Appender;
use crate::console;
use crate::log::APP_INFO;
use crate::log::AppInfo;
use crate::log::Message;
use crate::log::SENDER;
use crate::metrics::Collector;
use crate::metrics::Metrics;
use crate::metrics::MetricsCollector;
use crate::schedule::Scheduler;
use crate::task;
use crate::web::router::Router;
use crate::web::server::HttpServer;
use crate::web::server::HttpServerConfig;

pub mod diagnostic;

pub use tokio_util::sync::CancellationToken;

pub struct System<S = Init> {
    token: CancellationToken,
    tracker: TaskTracker,
    // what works for the services and the tasks of the executor, stopped after them
    daemon_token: CancellationToken,
    daemon_tracker: TaskTracker,
    // what the app serves and consumes, added as it starts and read by `GET /_sys/api`
    api: Arc<Mutex<ApiDefinition>>,
    // collected until `run` starts the collector daemon, as what has metrics is often built after `start_logger`
    collectors: Vec<Collector>,
    // routes collected until `run` binds the sys server
    sys_router: Router,
    state: S,
}

/// Setup phase, nothing is running yet.
pub struct Init;

/// Running phase, the appender daemon owns the channel, services can start.
pub struct Running;

impl System<Init> {
    pub fn init(app: &'static str) -> System<Init> {
        let host = hostname();

        let token = CancellationToken::new();
        let _result = APP_INFO.set(AppInfo { app, host });

        listen_shutdown_signal(token.clone());

        System {
            token,
            tracker: TaskTracker::new(),
            daemon_token: CancellationToken::new(),
            daemon_tracker: TaskTracker::new(),
            api: Arc::new(Mutex::new(ApiDefinition::new(app))),
            collectors: vec![Box::new(task::executor().metrics())],
            sys_router: Router::default(),
            state: Init,
        }
    }

    pub fn start_logger(self, mut appender: impl Appender) -> System<Running> {
        let System { token, tracker, daemon_token, daemon_tracker, api, collectors, sys_router, state: Init } = self;

        let (sender, mut receiver) = mpsc::unbounded_channel();
        SENDER.set(sender).unwrap_or_else(|_| panic!("appender can only start once"));

        let appender_token = daemon_token.clone();
        daemon_tracker.spawn(async move {
            let mut draining = false;
            loop {
                tokio::select! {
                    // on shutdown, close the channel and keep looping to drain what is left
                    () = appender_token.cancelled(), if !draining => {
                        draining = true;
                        receiver.close();
                    }
                    Some(message) = receiver.recv() => match message {
                        Message::Action(action) => appender.append_action(action).await,
                        Message::Metrics(metrics) => appender.append_metrics(metrics).await,
                    },
                    else => break,
                }
            }
            appender.flush().await;
            console!("appender stopped");
        });

        System { token, tracker, daemon_token, daemon_tracker, api, collectors, sys_router, state: Running }
    }
}

impl<S> System<S> {
    /// Adds stats to the metrics record, e.g. of a db pool or a consumer; whoever owns the stats defines the keys
    /// and whether they are counted per instance or process-wide, see spec/metrics.md.
    pub fn add_metrics(&mut self, metrics: impl Fn(&mut Metrics) + Send + 'static) {
        self.collectors.push(Box::new(metrics));
    }

    /// Adds what the app chooses to list in `GET /_sys/api`, e.g. `consumer.api()`, see spec/api_definition.md.
    pub fn add_api(&mut self, api: impl FnOnce(&mut ApiDefinition)) {
        api(&mut self.api.lock().unwrap());
    }

    /// Adds routes to the sys server, which `run` binds on loopback with the sys routes, e.g. `scheduler.routes()`
    /// or internal ops routes of the app, see spec/api_definition.md.
    pub fn add_sys_routes(&mut self, router: impl Into<Router>) {
        self.sys_router = mem::take(&mut self.sys_router).merge(router);
    }
}

impl System<Running> {
    /// Starts the http server with its metrics and the `#[api]` services of the router listed in `GET /_sys/api`.
    pub fn start_http_server(&mut self, server: HttpServer, router: Router) {
        self.add_metrics(server.metrics());
        self.add_api(router.api());
        self.start_service(|token| server.start(router, token));
    }

    /// Starts the scheduler with its jobs listed in `GET /_sys/api` and its trigger route on the sys server.
    pub fn start_scheduler<S>(&mut self, scheduler: Scheduler<S>, state: Arc<S>)
    where
        S: Send + Sync + 'static,
    {
        self.add_api(scheduler.api());
        self.add_sys_routes(scheduler.routes(Arc::clone(&state)));
        self.start_service(|token| scheduler.start(state, token));
    }

    /// Starts anything else, or a server / scheduler wired by hand, e.g. `consumer.start(state, token)`;
    /// its metrics, api and sys routes are added apart.
    pub fn start_service<T, F>(&self, task: T)
    where
        T: FnOnce(CancellationToken) -> F,
        F: Future<Output = ()> + Send + 'static,
    {
        self.tracker.spawn(task(self.token.clone()));
    }

    /// Starts what works for the services in the background, e.g. a producer, told to stop once they and the tasks of
    /// `spawn_action!` ended. The logger stops at the same time, so from then on it must not log an action.
    pub fn start_daemon<T, F>(&self, task: T)
    where
        T: FnOnce(CancellationToken) -> F,
        F: Future<Output = ()> + Send + 'static,
    {
        self.daemon_tracker.spawn(task(self.daemon_token.clone()));
    }

    /// Starts the metrics collector and the sys server on loopback, waits until every service stops on shutdown,
    /// then calls `shutdown`.
    pub async fn run(mut self) {
        let collector = MetricsCollector::new(mem::take(&mut self.collectors));
        let sender = SENDER.get().expect("sender is set by start_logger").clone();
        self.start_daemon(|token| collector.start(token, sender));

        let router = mem::take(&mut self.sys_router)
            .merge(diagnostic::routes())
            .merge(diagnostic::api_routes(Arc::clone(&self.api)));
        // the port is taken by another process of the host in dev, e.g. an example beside the app, which runs without
        match TcpListener::bind("127.0.0.1:8081").await {
            Ok(listener) => {
                let server = HttpServer::new(HttpServerConfig::default());
                self.start_service(|token| server.start_with_listener(listener, router, token));
            }
            Err(error) => console!("WARN sys server not started, failed to bind 127.0.0.1:8081, error={error}"),
        }
        self.tracker.close();
        self.tracker.wait().await;
        self.shutdown().await;
    }

    /// The end of an app without services, e.g. a script; `run` calls it for a server.
    /// Gives the `spawn_action!` tasks 15s to finish, then stops the daemons, which send what they still hold.
    // lint: expect(unused_pub) api for other workspaces
    pub async fn shutdown(self) {
        task::executor().shutdown(Duration::from_secs(15)).await;
        self.daemon_token.cancel();
        self.daemon_tracker.close();
        self.daemon_tracker.wait().await;
    }
}

pub fn app() -> Option<&'static str> {
    APP_INFO.get().map(|info| info.app)
}

pub fn host() -> Option<&'static str> {
    APP_INFO.get().map(|info| info.host.as_str())
}

fn hostname() -> String {
    let mut buf = [0_u8; 256];
    let ret = unsafe { libc::gethostname(buf.as_mut_ptr().cast::<libc::c_char>(), buf.len()) };
    assert!(ret == 0, "failed to get hostname, error={}", Error::last_os_error());
    // ensure NUL-terminated (POSIX doesn't guarantee it on truncation)
    if let Some(last) = buf.last_mut() {
        *last = 0;
    }
    let hostname = unsafe { CStr::from_ptr(buf.as_ptr().cast::<libc::c_char>()) };
    hostname.to_string_lossy().to_string()
}

fn listen_shutdown_signal(token: CancellationToken) {
    tokio::spawn(async move {
        let ctrl_c = async {
            signal::ctrl_c().await.expect("failed to listen ctrl+c");
        };

        #[cfg(unix)]
        let terminate = async {
            use tokio::signal::unix::SignalKind;

            signal::unix::signal(SignalKind::terminate()).expect("failed to listen signal").recv().await;
        };

        #[cfg(not(unix))]
        let terminate = std::future::pending::<()>();

        tokio::select! {
            () = ctrl_c => {},
            () = terminate => {},
        }

        console!("received shutdown signal");
        token.cancel();
    });
}

#[cfg(test)]
mod tests {
    use crate::system::hostname;

    #[test]
    fn hostname_normal() {
        assert!(!hostname().is_empty());
    }
}
