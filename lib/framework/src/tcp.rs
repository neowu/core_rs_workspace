use std::time::Duration;

use socket2::SockRef;
use socket2::TcpKeepalive;
use tokio::net::TcpStream;
use tokio::net::ToSocketAddrs;
use tokio::time::sleep;
use tokio::time::timeout;

use crate::exception::Exception;
use crate::log;

// an address that is gone may not refuse, e.g. the ip of a deleted pod
const CONNECT_TIMEOUT: Duration = Duration::from_secs(2);
const RETRY_INTERVAL: Duration = Duration::from_secs(1);

/// Opens a connection for a pooled client that owns its socket. A silent peer closes it in about 30s, idle or with
/// unacked data, see spec/postgres.md.
pub async fn connect(addr: impl ToSocketAddrs) -> Result<TcpStream, Exception> {
    let stream = TcpStream::connect(addr).await?;
    stream.set_nodelay(true)?;
    let socket = SockRef::from(&stream);
    socket.set_tcp_keepalive(
        &TcpKeepalive::new().with_time(Duration::from_secs(25)).with_interval(Duration::from_secs(2)).with_retries(3),
    )?;
    #[cfg(target_os = "linux")]
    socket.set_tcp_user_timeout(Some(Duration::from_secs(30)))?;
    Ok(stream)
}

/// Retries until the server accepts, e.g. while its pod restarts, see spec/postgres.md. It never gives up, the caller
/// bounds it, as the checkout timeout of the pool does.
pub async fn connect_with_retry(host: &str, port: u16) -> TcpStream {
    loop {
        match timeout(CONNECT_TIMEOUT, connect((host, port))).await {
            Ok(Ok(stream)) => return stream,
            Ok(Err(err)) => {
                log!("failed to connect, will retry, server={host}:{port}, error={}", err.message);
            }
            Err(_elapsed) => {
                log!("connect timed out, will retry, server={host}:{port}");
            }
        }
        sleep(RETRY_INTERVAL).await;
    }
}
