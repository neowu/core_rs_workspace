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
use socket2::SockRef;
use socket2::TcpKeepalive;
use tokio::net::TcpStream;
use tokio::time;
use tokio::time::sleep;
use tokio::time::timeout;
use tokio::time::timeout_at;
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
// detect peers silently dropped by lb/nat, same as reqwest default
const TCP_KEEPALIVE: Duration = Duration::from_secs(15);

pub struct HttpClient {
    tls: TlsConnector,
    resolver: Option<FallbackDnsResolver>,
    prefer_http2: bool,
    connect_timeout: Duration,
    timeout: Duration,
    pool_idle_timeout: Duration,
    retry: RetryConfig,
    // key = scheme://host:port
    pool: Mutex<HashMap<String, Vec<IdleConnection>>>,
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
    // covers the whole request, connect included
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
    pub const fn internal_only() -> HttpClientConfig {
        HttpClientConfig {
            accept_invalid_cert: true,
            accept_certs: Some(vec![]),
            connect_timeout: Duration::from_secs(5),
            timeout: Duration::from_secs(30),
            pool_idle_timeout: Duration::from_secs(90),
            retry: RetryConfig { max_attempts: 3, interval: Duration::from_millis(500) },
            prefer_http2: true,
            enable_fallback_dns_cache: false,
        }
    }
}

#[derive(Clone)]
pub struct HttpRequest {
    method: Method,
    uri: Uri,
    https: bool,
    host: String,
    port: u16,
    pub headers: HeaderMap,
    // Bytes to share across retries without copying
    body: Option<Bytes>,
    // pool key = scheme://host:port
    key: String,
}

impl HttpRequest {
    pub fn new(method: Method, url: impl Into<String>) -> Result<HttpRequest, Exception> {
        let url = url.into();
        let uri: Uri = url.parse().map_err(|err| exception!(source = err, "invalid url, url={url}"))?;
        // userinfo is forbidden in host header and :authority, url is not logged as it contains credentials
        let authority = uri.authority().map_or("", Authority::as_str);
        if authority.contains('@') {
            let host = uri.host().unwrap_or_default();
            return Err(exception!("url must not contain userinfo, host={host}"));
        }
        let https = match uri.scheme_str() {
            Some("https") => true,
            Some("http") => false,
            _ => return Err(exception!("invalid url scheme, url={url}")),
        };
        // ipv6 host is in brackets, e.g. [::1]
        let host = uri
            .host()
            .ok_or_else(|| exception!("invalid url host, url={url}"))?
            .trim_start_matches('[')
            .trim_end_matches(']')
            .to_owned();
        // uri parsing doesn't validate port, port_u16() returns None for both absent and invalid port
        let port = match authority.rsplit_once(':') {
            Some((_, port)) if !port.is_empty() && !port.ends_with(']') => {
                port.parse().map_err(|err| exception!(source = err, "invalid url port, url={url}"))?
            }
            _ => {
                if https {
                    443
                } else {
                    80
                }
            }
        };
        let key = format!("{}://{host}:{port}", if https { "https" } else { "http" });
        Ok(HttpRequest { method, uri, https, host, port, key, headers: HeaderMap::new(), body: None })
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

struct SendError {
    error: Exception,
    // whether the request was written to a connection, the server may have executed it
    sent: bool,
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
        let max_attempts = self.retry.max_attempts.max(1);
        let interval = self.retry.interval;

        let mut attempt: u32 = 0;
        let (deadline, connection, response) = loop {
            attempt += 1;
            // timeout covers connect, request and reading body
            let deadline = time::Instant::now() + self.timeout;
            match self.send(&request, deadline).await {
                Ok((connection, response)) => {
                    let status = response.status();
                    if status != StatusCode::SERVICE_UNAVAILABLE || attempt >= max_attempts {
                        break (deadline, connection, response);
                    }
                    warn!(
                        error_code = HTTP_REQUEST_FAILED,
                        "http request failed, retry soon, attempt={attempt}, status={}",
                        status.as_str()
                    );
                }
                Err(SendError { error: err, sent }) => {
                    // not sent is safe to retry, otherwise the server may have executed it
                    if (sent && !request.method.is_idempotent()) || attempt >= max_attempts {
                        return Err(exception!(code = HTTP_REQUEST_FAILED, source = err, "http request failed"));
                    }
                    warn!(
                        error_code = HTTP_REQUEST_FAILED,
                        "http request failed, retry soon, attempt={attempt}, error={err}"
                    );
                }
            }
            // after the match, not to hold the 503 response and its connection during backoff
            sleep(interval * attempt).await;
        };

        let status = response.status();
        log!("[response] status={}", status.as_str());

        let (parts, body) = response.into_parts();
        let headers = parts.headers;
        log_headers(&headers);

        let body = timeout_at(deadline, body.collect())
            .await
            .map_err(|err| exception!(source = err, "http request timeout"))??
            .to_bytes();
        // http1 connection is reusable only after response body is fully read
        if matches!(connection, Connection::Http1(_)) {
            self.release(&request.key, connection);
        }
        if let Some(content_type) = headers.get(header::CONTENT_TYPE).and_then(|value| value.to_str().ok())
            && (content_type.contains("json") || content_type.contains("text"))
        {
            log!("[response] body={}", String::from_utf8_lossy(&body));
        }
        stats!(http_read_bytes = body.len());

        Ok(HttpResponse { status, headers, body })
    }

    // lint: expect(unused_pub) api for other workspaces
    pub async fn sse(&self, mut request: HttpRequest) -> Result<EventSource, Exception> {
        let _span = span!("http");
        request.headers.insert(header::ACCEPT, TEXT_EVENT_STREAM);

        // timeout only covers until response headers, the event stream is long lived
        // http1 connection is not returned to pool, it closes after stream ends
        let deadline = time::Instant::now() + self.timeout;
        let (_, response) = self.send(&request, deadline).await.map_err(|err| err.error)?;
        let status = response.status();
        log!("[response] status={}", status.as_str());

        log_headers(response.headers());

        let content_type = response.headers().get(header::CONTENT_TYPE).cloned();
        if status == StatusCode::OK
            && let Some(ref content_type) = content_type
            && content_type.as_bytes().starts_with(b"text/event-stream")
        {
            let stream = BodyDataStream::new(response.into_body());
            Ok(EventSource::new(Box::pin(stream.map_err(|err| exception!(source = err, "failed to read sse stream")))))
        } else {
            let message = format!("invalid sse response, status={}, content_type={content_type:?}", status.as_str());
            // body is read only for logging, its failure must not hide status and content type
            match timeout_at(deadline, response.into_body().collect()).await {
                Ok(Ok(body)) => {
                    log!("[response] body={}", String::from_utf8_lossy(&body.to_bytes()));
                    Err(exception!("{message}"))
                }
                Ok(Err(err)) => Err(exception!(source = err, "{message}, body=failed")),
                Err(err) => Err(exception!(source = err, "{message}, body=timeout")),
            }
        }
    }

    // deadline is applied per step, to tell whether a timeout hit before the request was sent
    async fn send(
        &self,
        request: &HttpRequest,
        deadline: time::Instant,
    ) -> Result<(Connection, Response<Incoming>), SendError> {
        loop {
            let connect = async {
                match self.checkout(&request.key).await {
                    Some(connection) => Ok((connection, true)),
                    None => timeout(self.connect_timeout, self.connect(request))
                        .await
                        .map_err(|err| exception!(source = err, "http connect timeout"))
                        .flatten()
                        .map(|connection| (connection, false)),
                }
            };
            let (mut connection, pooled) = timeout_at(deadline, connect)
                .await
                .map_err(|err| exception!(source = err, "http request timeout"))
                .flatten()
                .map_err(|error| SendError { error, sent: false })?;
            // a pooled http2 connection never left the pool, a new one is shared right away
            if !pooled && let Some(shared) = connection.shared() {
                self.release(&request.key, shared);
            }
            let http_request = create_request(request, matches!(connection, Connection::Http2(_)))
                .map_err(|error| SendError { error, sent: false })?;
            match timeout_at(deadline, connection.send(http_request)).await {
                Ok(Ok(response)) => return Ok((connection, response)),
                // pooled connection was closed by peer before request was sent, safe to retry
                Ok(Err(err)) if pooled && err.is_canceled() => {}
                Ok(Err(err)) => return Err(SendError { error: err.into(), sent: true }),
                Err(err) => {
                    return Err(SendError { error: exception!(source = err, "http request timeout"), sent: true });
                }
            }
        }
    }

    async fn checkout(&self, key: &str) -> Option<Connection> {
        loop {
            let IdleConnection { mut connection, idle_at } = {
                let mut pool = self.pool.lock().unwrap();
                let connections = pool.get_mut(key)?;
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

    fn release(&self, key: &str, connection: Connection) {
        let mut pool = self.pool.lock().unwrap();
        let connections = pool.entry(key.to_owned()).or_default();
        connections.retain(|idle| !idle.connection.is_closed() && idle.idle_at.elapsed() < self.pool_idle_timeout);
        if connections.len() >= POOL_MAX_IDLE_PER_ORIGIN {
            // evict the oldest, least likely to be reused as checkout pops the newest
            connections.remove(0);
        }
        connections.push(IdleConnection { connection, idle_at: Instant::now() });
    }

    async fn connect(&self, request: &HttpRequest) -> Result<Connection, Exception> {
        log!("[connect] {}", request.key);
        let stream = if let Some(resolver) = &self.resolver {
            let mut addrs = resolver.lookup(&request.host).await?;
            for addr in &mut addrs {
                addr.set_port(request.port);
            }
            TcpStream::connect(addrs.as_slice()).await?
        } else {
            TcpStream::connect((request.host.as_str(), request.port)).await?
        };
        stream.set_nodelay(true)?;
        SockRef::from(&stream).set_tcp_keepalive(
            &TcpKeepalive::new().with_time(TCP_KEEPALIVE).with_interval(TCP_KEEPALIVE).with_retries(3),
        )?;

        if request.https {
            let server_name = ServerName::try_from(request.host.clone())?;
            let stream = self.tls.connect(server_name, stream).await?;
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
