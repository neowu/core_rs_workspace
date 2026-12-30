use std::collections::HashMap;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;
use std::time::Instant;

use bytes::Bytes;
use futures::TryStreamExt as _;
use http::Request;
use http::Response;
use http::Uri;
use http::uri::Authority;
use http::uri::PathAndQuery;
use http_body_util::BodyDataStream;
use http_body_util::BodyExt as _;
use http_body_util::Full;
use hyper::body::Incoming;
use hyper_util::rt::TokioIo;
use tokio::time::sleep;
use tokio::time::timeout;
use tokio_rustls::TlsConnector;
use tokio_rustls::rustls::pki_types::ServerName;

use crate::exception;
use crate::exception::Exception;
use crate::http::connection::Connection;
use crate::http::connection::handshake;
use crate::http::dns::FallbackDnsResolver;
use crate::http::error_code::HTTP_REQUEST_FAILED;
use crate::log;
use crate::span;
use crate::stats;
use crate::tcp;
use crate::warn;

mod connection;
mod dns;
mod sse;
mod tls;

pub use http::HeaderMap;
pub use http::HeaderName;
pub use http::HeaderValue;
pub use http::Method;
pub use http::StatusCode;
pub use http::header;
pub use sse::Event;
pub use sse::EventSource;
pub use tokio_rustls::rustls::pki_types::CertificateDer;
pub use tokio_rustls::rustls::pki_types::pem::PemObject;
pub use tokio_stream::StreamExt;

pub mod error_code {
    use crate::exception::ErrorCode;

    // lint: expect(unused_pub) api for other workspaces
    pub const HTTP_REQUEST_FAILED: ErrorCode = ErrorCode::new("HTTP_REQUEST_FAILED");
    // lint: expect(unused_pub) api for other workspaces
    pub const DNS_RESOLVE_FAILED: ErrorCode = ErrorCode::new("DNS_RESOLVE_FAILED");
}

pub const APPLICATION_JSON: HeaderValue = HeaderValue::from_static("application/json");
pub const TEXT_PLAIN: HeaderValue = HeaderValue::from_static("text/plain; charset=utf-8");
// lint: expect(unused_pub) api for other workspaces
pub const TEXT_HTML: HeaderValue = HeaderValue::from_static("text/html; charset=utf-8");
// lint: expect(unused_pub) api for other workspaces
pub const TEXT_EVENT_STREAM: HeaderValue = HeaderValue::from_static("text/event-stream");
// a request body of this type is binary, it is not written to the action log
pub const APPLICATION_OCTET_STREAM: HeaderValue = HeaderValue::from_static("application/octet-stream");

// bound sockets kept after a burst of concurrent http1 requests
const POOL_MAX_IDLE_PER_ORIGIN: usize = 32;

pub struct HttpClient {
    tls: TlsConnector,
    resolver: Option<FallbackDnsResolver>,
    prefer_http2: bool,
    connect_timeout: Duration,
    timeout: Duration,
    pool_idle_timeout: Duration,
    retry: RetryConfig,
    pool: Mutex<HashMap<Origin, Vec<IdleConnection>>>,
}

#[derive(Clone)]
pub struct RetryConfig {
    pub max_attempts: u32,
    pub interval: Duration,
}

pub struct HttpClientConfig {
    pub accept_invalid_cert: bool,
    // only trust these certs instead of platform roots
    pub accept_certs: Option<Vec<CertificateDer<'static>>>,
    // dns, tcp connect and tls handshake of a new connection, an address that is gone may never answer
    pub connect_timeout: Duration,
    // per attempt: connect, request and reading the body
    pub timeout: Duration,
    // must be shorter than the keep alive timeout of the server, otherwise a request can hit a closing connection
    pub pool_idle_timeout: Duration,
    pub retry: RetryConfig,
    // h2c for http, https always negotiates via alpn
    pub prefer_http2: bool,
    // reuse the last resolved addrs when dns fails, for stable service ips, refer to FallbackDnsResolver
    pub enable_fallback_dns_cache: bool,
}

impl Default for HttpClientConfig {
    // for docker image used on cloud env, must install "ca-certificates"
    fn default() -> HttpClientConfig {
        HttpClientConfig {
            accept_invalid_cert: false,
            accept_certs: None,
            connect_timeout: Duration::from_secs(5),
            timeout: Duration::from_secs(30),
            pool_idle_timeout: Duration::from_secs(90),
            retry: RetryConfig { max_attempts: 1, interval: Duration::from_millis(500) },
            prefer_http2: false,
            enable_fallback_dns_cache: false,
        }
    }
}

impl HttpClientConfig {
    // use to call internal services with self signed certs and http2
    pub fn internal_only() -> HttpClientConfig {
        HttpClientConfig {
            accept_invalid_cert: true,
            retry: RetryConfig { max_attempts: 3, interval: Duration::from_millis(500) },
            prefer_http2: true,
            ..HttpClientConfig::default()
        }
    }
}

#[derive(Clone, PartialEq, Eq, Hash)]
struct Origin {
    https: bool,
    authority: Authority,
}

#[derive(Clone)]
pub struct HttpRequest {
    method: Method,
    uri: Uri,
    origin: Origin,
    port: u16,
    pub headers: HeaderMap,
    // Bytes to share across retries without copying
    body: Option<Bytes>,
}

impl HttpRequest {
    pub fn new(method: Method, url: impl Into<String>) -> Result<HttpRequest, Exception> {
        let url = url.into();
        let uri: Uri = url.parse().map_err(|err| exception!(source = err, "invalid url, url={url}"))?;
        let https = match uri.scheme_str() {
            Some("https") => true,
            Some("http") => false,
            _ => return Err(exception!("invalid url scheme, url={url}")),
        };
        let authority = uri.authority().ok_or_else(|| exception!("invalid url host, url={url}"))?.clone();
        // userinfo is forbidden in host header and :authority, url is not logged as it contains credentials
        if authority.as_str().contains('@') {
            return Err(exception!("url must not contain userinfo, host={}", authority.host()));
        }
        // uri parsing doesn't validate port, port_u16() returns None for both absent and invalid port
        let port = match &authority.as_str()[authority.host().len()..] {
            "" | ":" if https => 443,
            "" | ":" => 80,
            port => port[1..].parse().map_err(|err| exception!(source = err, "invalid url port, url={url}"))?,
        };
        Ok(HttpRequest {
            method,
            uri,
            origin: Origin { https, authority },
            port,
            headers: HeaderMap::new(),
            body: None,
        })
    }

    pub fn header(&mut self, name: HeaderName, value: &str) -> Result<(), Exception> {
        self.headers.insert(
            name,
            HeaderValue::from_str(value)
                .map_err(|err| exception!(source = err, "invalid header value, value={value}"))?,
        );
        Ok(())
    }

    pub fn body(&mut self, body: impl Into<Bytes>, content_type: HeaderValue) {
        self.body = Some(body.into());
        self.headers.insert(header::CONTENT_TYPE, content_type);
    }
}

pub struct HttpResponse {
    pub status: StatusCode,
    pub headers: HeaderMap,
    pub body: Bytes,
}

impl HttpResponse {
    pub fn text(&self) -> Result<&str, Exception> {
        str::from_utf8(&self.body).map_err(|err| exception!(source = err, "response body is not utf-8"))
    }
}

struct IdleConnection {
    connection: Connection,
    idle_at: Instant,
}

impl HttpClient {
    pub fn new(config: HttpClientConfig) -> HttpClient {
        HttpClient {
            tls: TlsConnector::from(Arc::new(tls::tls_config(&config))),
            resolver: config.enable_fallback_dns_cache.then(FallbackDnsResolver::default),
            prefer_http2: config.prefer_http2,
            connect_timeout: config.connect_timeout,
            timeout: config.timeout,
            pool_idle_timeout: config.pool_idle_timeout,
            retry: config.retry,
            pool: Mutex::new(HashMap::new()),
        }
    }

    pub async fn execute(&self, request: HttpRequest) -> Result<HttpResponse, Exception> {
        let _span = span!("http");
        let mut attempt = 1;
        loop {
            let last = attempt >= self.retry.max_attempts;
            // the server may have executed the request, only an idempotent one can be sent again
            let mut executed = false;
            let result = timeout(self.timeout, self.attempt(&request, last, &mut executed))
                .await
                .map_err(|err| exception!(source = err, "http request timeout"))
                .flatten();
            match result {
                Ok(response) => return Ok(response),
                Err(err) if last || (executed && !request.method.is_idempotent()) => {
                    return Err(exception!(code = HTTP_REQUEST_FAILED, source = err, "http request failed"));
                }
                Err(err) => {
                    warn!(
                        error_code = HTTP_REQUEST_FAILED,
                        "http request failed, retry soon, attempt={attempt}, error={err}"
                    );
                }
            }
            sleep(self.retry.interval * attempt).await;
            attempt += 1;
        }
    }

    // lint: expect(unused_pub) api for other workspaces
    pub async fn sse(&self, mut request: HttpRequest) -> Result<EventSource, Exception> {
        let _span = span!("http");
        request.headers.insert(header::ACCEPT, TEXT_EVENT_STREAM);

        // timeout only covers until response headers, the event stream is long lived
        // http1 connection is not returned to pool, it closes after stream ends
        let (_, response) = timeout(self.timeout, self.send(&request, &mut false))
            .await
            .map_err(|err| exception!(source = err, "http request timeout"))??;
        let status = response.status();
        let content_type = response.headers().get(header::CONTENT_TYPE).cloned();
        if status == StatusCode::OK
            && let Some(ref content_type) = content_type
            && content_type.as_bytes().starts_with(b"text/event-stream")
        {
            let stream = BodyDataStream::new(response.into_body());
            return Ok(EventSource::new(Box::pin(
                stream.map_err(|err| exception!(source = err, "failed to read sse stream")),
            )));
        }
        // body is read only for logging, its failure must not hide status and content type
        if let Ok(Ok(body)) = timeout(self.timeout, response.into_body().collect()).await {
            log!("[response] body={}", String::from_utf8_lossy(&body.to_bytes()));
        }
        Err(exception!("invalid sse response, status={}, content_type={content_type:?}", status.as_str()))
    }

    async fn attempt(&self, request: &HttpRequest, last: bool, executed: &mut bool) -> Result<HttpResponse, Exception> {
        let (connection, response) = self.send(request, executed).await?;
        // refused before processing, drop the connection, the next one may reach another instance
        if response.status() == StatusCode::SERVICE_UNAVAILABLE && !last {
            *executed = false;
            return Err(exception!("service unavailable, status=503"));
        }
        let (parts, body) = response.into_parts();
        let body = body.collect().await?.to_bytes();
        // http1 connection is reusable only after response body is fully read
        if matches!(connection, Connection::Http1(_)) {
            self.release(&request.origin, connection);
        }
        if let Some(content_type) = parts.headers.get(header::CONTENT_TYPE).and_then(|value| value.to_str().ok())
            && (content_type.contains("json") || content_type.contains("text"))
        {
            log!("[response] body={}", String::from_utf8_lossy(&body));
        }
        stats!(http_read_bytes = body.len());
        Ok(HttpResponse { status: parts.status, headers: parts.headers, body })
    }

    async fn send(
        &self,
        request: &HttpRequest,
        executed: &mut bool,
    ) -> Result<(Connection, Response<Incoming>), Exception> {
        loop {
            let (mut connection, pooled) = match self.checkout(&request.origin).await {
                Some(connection) => (connection, true),
                None => (self.connect(request).await?, false),
            };
            let http_request = create_request(request, matches!(connection, Connection::Http2(_)))?;
            *executed = true;
            match connection.send(http_request).await {
                Ok(response) => {
                    log!("[response] status={}", response.status().as_str());
                    log_headers(response.headers());
                    return Ok((connection, response));
                }
                Err(err) => {
                    // canceled: the peer closed the connection before the request was written
                    *executed = !err.is_canceled();
                    if *executed || !pooled {
                        return Err(err.into());
                    }
                }
            }
        }
    }

    async fn checkout(&self, origin: &Origin) -> Option<Connection> {
        loop {
            let IdleConnection { mut connection, idle_at } = {
                let mut pool = self.pool.lock().unwrap();
                let connections = pool.get_mut(origin)?;
                let idle = connections.last_mut()?;
                // http2 stays in the pool while in use, otherwise a concurrent request on another thread
                // can find it missing in between and open another connection
                if let Some(shared) = idle.connection.shared()
                    && !idle.connection.is_closed()
                    && idle.idle_at.elapsed() < self.pool_idle_timeout
                {
                    idle.idle_at = Instant::now();
                    return Some(shared);
                }
                connections.pop()?
            };
            if idle_at.elapsed() < self.pool_idle_timeout && connection.ready().await.is_ok() {
                return Some(connection);
            }
        }
    }

    fn release(&self, origin: &Origin, connection: Connection) {
        let mut pool = self.pool.lock().unwrap();
        let connections = pool.entry(origin.clone()).or_default();
        if matches!(connection, Connection::Http2(_)) {
            // one is enough, requests that raced to connect finish on their own
            connections.clear();
        }
        connections.retain(|idle| !idle.connection.is_closed() && idle.idle_at.elapsed() < self.pool_idle_timeout);
        if connections.len() >= POOL_MAX_IDLE_PER_ORIGIN {
            // evict the oldest, least likely to be reused as checkout pops the newest
            connections.remove(0);
        }
        connections.push(IdleConnection { connection, idle_at: Instant::now() });
    }

    async fn connect(&self, request: &HttpRequest) -> Result<Connection, Exception> {
        let connection = timeout(self.connect_timeout, self.open(request))
            .await
            .map_err(|err| exception!(source = err, "http connect timeout"))??;
        // http2 is shared right away, http1 only after its response is read
        if let Some(shared) = connection.shared() {
            self.release(&request.origin, shared);
        }
        Ok(connection)
    }

    async fn open(&self, request: &HttpRequest) -> Result<Connection, Exception> {
        let Origin { https, authority } = &request.origin;
        // ipv6 host is in brackets, e.g. [::1]
        let host = authority.host().trim_start_matches('[').trim_end_matches(']');
        log!("[connect] host={host}, port={}, https={https}", request.port);
        let stream = if let Some(resolver) = &self.resolver {
            let mut addrs = resolver.lookup(host).await?;
            for addr in &mut addrs {
                addr.set_port(request.port);
            }
            tcp::connect(addrs.as_slice()).await?
        } else {
            tcp::connect((host, request.port)).await?
        };
        if *https {
            let stream = self.tls.connect(ServerName::try_from(host.to_owned())?, stream).await?;
            let http2 = stream.get_ref().1.alpn_protocol() == Some(b"h2");
            handshake(TokioIo::new(stream), http2).await
        } else {
            handshake(TokioIo::new(stream), self.prefer_http2).await
        }
    }
}

fn log_headers(headers: &HeaderMap) {
    for (key, value) in headers {
        log!("[header] {key}={value:?}");
    }
}

fn create_request(request: &HttpRequest, http2: bool) -> Result<Request<Full<Bytes>>, Exception> {
    log!("[request] method={}, url={}", request.method.as_str(), request.uri);
    let mut http_request = Request::new(Full::new(request.body.clone().unwrap_or_default()));
    *http_request.method_mut() = request.method.clone();
    // http2 takes :scheme/:authority from absolute uri, http1 sends origin-form uri with host header
    *http_request.uri_mut() = if http2 {
        request.uri.clone()
    } else {
        Uri::from(request.uri.path_and_query().cloned().unwrap_or_else(|| PathAndQuery::from_static("/")))
    };
    let headers = http_request.headers_mut();
    *headers = request.headers.clone();
    if !http2 && !headers.contains_key(header::HOST) {
        headers.insert(header::HOST, HeaderValue::from_str(request.uri.authority().map_or("", Authority::as_str))?);
    }
    log_headers(http_request.headers());
    if let Some(ref body) = request.body {
        if request.headers.get(header::CONTENT_TYPE) != Some(&APPLICATION_OCTET_STREAM) {
            log!("[request] body={}", String::from_utf8_lossy(body));
        }
        stats!(http_write_bytes = body.len());
    }
    Ok(http_request)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_url() {
        let port = |url| HttpRequest::new(Method::GET, url).map(|request| request.port).ok();
        assert_eq!(port("http://example.com/path"), Some(80));
        assert_eq!(port("https://example.com"), Some(443));
        assert_eq!(port("http://example.com:8080/path"), Some(8080));
        assert_eq!(port("http://example.com:/path"), Some(80));
        assert_eq!(port("http://user:pass@example.com/path"), None);
        assert_eq!(port("http://user@example.com:8080/path"), None);
        assert_eq!(port("http://[::1]/path"), Some(80));
        assert_eq!(port("http://[::1]:8080/path"), Some(8080));
        assert_eq!(port("http://example.com:99999/path"), None);
        assert_eq!(port("https://example.com:abc"), None);
        assert_eq!(port("http://[::1]:99999"), None);
    }

    #[test]
    fn create_request_host() {
        let mut request = HttpRequest::new(Method::GET, "http://example.com:8080/path?k=v").unwrap();

        let http1 = create_request(&request, false).unwrap();
        assert_eq!(http1.uri(), "/path?k=v");
        assert_eq!(http1.headers()[header::HOST], "example.com:8080");

        let http2 = create_request(&request, true).unwrap();
        assert_eq!(http2.uri(), "http://example.com:8080/path?k=v");
        assert!(!http2.headers().contains_key(header::HOST));

        request.header(header::HOST, "custom.com").unwrap();
        let http1 = create_request(&request, false).unwrap();
        assert_eq!(http1.headers()[header::HOST], "custom.com");

        let request = HttpRequest::new(Method::GET, "https://example.com").unwrap();
        let http1 = create_request(&request, false).unwrap();
        assert_eq!(http1.uri(), "/");
        assert_eq!(http1.headers()[header::HOST], "example.com");
    }
}
