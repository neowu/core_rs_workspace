use std::time::Duration;

use socket2::SockRef;
use socket2::TcpKeepalive;
use tokio::net::TcpStream;

use crate::exception::Exception;

/// Opens a connection for a pooled client that owns its socket. A silent peer closes it in about 30s, idle or with
/// unacked data, see spec/postgres.md.
pub async fn connect(host: &str, port: u16) -> Result<TcpStream, Exception> {
    let stream = TcpStream::connect((host, port)).await?;
    stream.set_nodelay(true)?;
    let socket = SockRef::from(&stream);
    socket.set_tcp_keepalive(
        &TcpKeepalive::new().with_time(Duration::from_secs(25)).with_interval(Duration::from_secs(2)).with_retries(3),
    )?;
    #[cfg(target_os = "linux")]
    socket.set_tcp_user_timeout(Some(Duration::from_secs(30)))?;
    Ok(stream)
}
