use std::sync::Arc;
use std::sync::atomic::AtomicU32;
use std::sync::atomic::Ordering;
use std::time::Duration;

use framework::exception::Exception;
use framework::http::HeaderValue;
use framework::http::HttpClient;
use framework::http::HttpClientConfig;
use framework::http::HttpRequest;
use framework::http::HttpResponse;
use framework::http::Method;
use framework::schedule::JobContext;
use framework::schedule::Scheduler;
use framework::system::CancellationToken;
use framework::time::DateTime;
use framework::time::Offset;
use framework::time::SignedDuration;
use framework::web::server::HttpServer;
use framework::web::server::HttpServerConfig;
use framework_macro::e2e_test;
use tokio::net::TcpListener;
use tokio::sync::Notify;
use tokio::sync::mpsc;
use tokio::sync::mpsc::UnboundedSender;
use tokio::time::timeout;

const EAST_8: Offset = Offset::new(8, 0);

struct AppState {
    started: UnboundedSender<JobContext>,
    release: Notify,
    completed: AtomicU32,
}

async fn job(state: &AppState, context: JobContext) -> Result<(), Exception> {
    state.started.send(context)?;
    state.release.notified().await;
    state.completed.fetch_add(1, Ordering::Relaxed);
    Ok(())
}

async fn trigger(client: &HttpClient, url: &str, job: &str) -> Result<HttpResponse, Exception> {
    let mut request = HttpRequest::new(Method::PUT, url)?;
    request.body(format!(r#"{{"job":"{job}"}}"#), HeaderValue::from_static("application/json"));
    client.execute(request).await
}

// jobs are run through the sys route, so the test waits on no schedule
#[e2e_test]
async fn trigger_job() -> Result<(), Exception> {
    let (sender, mut started) = mpsc::unbounded_channel();
    let state = Arc::new(AppState { started: sender, release: Notify::new(), completed: AtomicU32::new(0) });

    // 12 hours away, the schedule never fires during the test
    let time = DateTime::now().with_timezone(EAST_8).add_duration(SignedDuration::from_hours(12))?.time();
    let mut scheduler = Scheduler::new(EAST_8);
    scheduler.schedule_daily("daily", job, time);

    // the test drives shutdown itself, System only cancels on a signal
    let shutdown_signal = CancellationToken::new();
    let server_shutdown_signal = CancellationToken::new();
    // the trigger route is served by its own server, as `System::run` serves the sys routes
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let url = format!("http://{}/_sys/job/trigger", listener.local_addr()?);
    let server = tokio::spawn(HttpServer::new(HttpServerConfig::default()).start_with_listener(
        listener,
        scheduler.routes(Arc::clone(&state)),
        server_shutdown_signal.clone(),
    ));
    let scheduler = tokio::spawn(scheduler.start(Arc::clone(&state), shutdown_signal.clone()));
    let client = HttpClient::new(HttpClientConfig { timeout: Duration::from_secs(2), ..Default::default() });

    // accepted without waiting for the job, which runs with the current time in the scheduler timezone
    let before = DateTime::now();
    let response = trigger(&client, &url, "daily").await?;
    assert_eq!(response.status, 202);
    let context = started.recv().await.unwrap();
    assert_eq!(context.name, "daily");
    assert_eq!(context.scheduled_time.timezone(), EAST_8);
    assert!(context.scheduled_time >= before && context.scheduled_time <= DateTime::now());

    // a job can run more than once at a time
    let response = trigger(&client, &url, "daily").await?;
    assert_eq!(response.status, 202);
    started.recv().await.unwrap();

    let response = trigger(&client, &url, "unknown").await?;
    assert_eq!(response.status, 404);
    assert!(response.text()?.contains("job not found, name=unknown"), "response={}", response.text()?);

    // once the schedule stops, a trigger is rejected, and the scheduler waits for the jobs still running
    shutdown_signal.cancel();
    timeout(Duration::from_secs(5), async {
        loop {
            let response = trigger(&client, &url, "daily").await?;
            if response.status == 500 {
                assert!(response.text()?.contains("scheduler is shut down, job=daily"));
                return Ok::<(), Exception>(());
            }
            // accepted before the scheduler stopped taking jobs, a run like the two above
            assert_eq!(response.status, 202);
        }
    })
    .await
    .expect("trigger must be rejected after shutdown")?;
    assert!(!scheduler.is_finished(), "scheduler must wait for running jobs");
    assert_eq!(state.completed.load(Ordering::Relaxed), 0);

    let mut runs = 2;
    while started.try_recv().is_ok() {
        runs += 1;
    }
    for _ in 0..runs {
        state.release.notify_one();
    }
    scheduler.await.unwrap();
    assert_eq!(state.completed.load(Ordering::Relaxed), runs);

    server_shutdown_signal.cancel();
    server.await.unwrap();
    Ok(())
}
