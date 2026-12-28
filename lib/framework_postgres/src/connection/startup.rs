use framework::exception;
use framework::exception::Exception;
use tokio::io::AsyncRead;
use tokio::io::AsyncWrite;

use super::scram::Scram;
use crate::message::Body;
use crate::message::MessageReader;
use crate::message::MessageWriter;
use crate::message::ServerError;

const SCRAM: &str = "SCRAM-SHA-256";

pub(crate) struct Login {
    pub(crate) user: String,
    pub(crate) password: String,
    // the server takes the one named as the user by default
    pub(crate) database: Option<String>,
    pub(crate) client: &'static str,
}

// returns the key to cancel a query of this connection with, the process id and the secret as they are sent back
pub(super) async fn login<S>(
    stream: &mut S,
    reader: &mut MessageReader,
    writer: &mut MessageWriter,
    login: &Login,
) -> Result<[u8; 8], Exception>
where
    S: AsyncRead + AsyncWrite + Unpin + Send,
{
    // a timestamp without time zone is converted in the time zone of the session, which must not depend on the server
    let mut params = vec![("user", login.user.as_str()), ("client_encoding", "UTF8"), ("TimeZone", "UTC")];
    if let Some(ref database) = login.database {
        params.push(("database", database));
    }
    if !login.client.is_empty() {
        params.push(("application_name", login.client));
    }
    writer.startup(&params)?;
    writer.send(stream).await?;

    let (kind, mut body) = authentication(stream, reader).await?;
    match kind {
        0 => {}
        10 => {
            if !supports(&mut body, SCRAM)? {
                return Err(exception!("unsupported authentication, {} is required", SCRAM));
            }
            authenticate(stream, reader, writer, &login.password).await?;
        }
        _ => return Err(exception!("unsupported authentication, type={kind}")),
    }

    let mut cancel_key = [0; 8];
    loop {
        let (kind, mut body) = next(stream, reader).await?;
        match kind {
            b'K' => cancel_key = body.array()?,
            b'Z' => return Ok(cancel_key),
            _ => return Err(unexpected(kind)),
        }
    }
}

async fn authenticate<S>(
    stream: &mut S,
    reader: &mut MessageReader,
    writer: &mut MessageWriter,
    password: &str,
) -> Result<(), Exception>
where
    S: AsyncRead + AsyncWrite + Unpin + Send,
{
    let scram = Scram::new()?;
    writer.sasl_initial_response(SCRAM, &scram.first_message())?;
    writer.send(stream).await?;

    let (kind, body) = authentication(stream, reader).await?;
    if kind != 11 {
        return Err(exception!("unexpected authentication, type={kind}"));
    }
    let (message, signature) = scram.final_message(password, str::from_utf8(body.data)?)?;
    writer.sasl_response(&message)?;
    writer.send(stream).await?;

    let (kind, body) = authentication(stream, reader).await?;
    if kind != 12 || body.data != signature.as_bytes() {
        return Err(exception!("server failed to prove it knows the password"));
    }
    let (kind, _) = authentication(stream, reader).await?;
    if kind != 0 {
        return Err(exception!("unexpected authentication, type={kind}"));
    }
    Ok(())
}

fn supports(mechanisms: &mut Body<'_>, name: &str) -> Result<bool, Exception> {
    loop {
        let mechanism = mechanisms.string()?;
        if mechanism.is_empty() || mechanism == name {
            return Ok(!mechanism.is_empty());
        }
    }
}

async fn authentication<'a, S>(stream: &mut S, reader: &'a mut MessageReader) -> Result<(i32, Body<'a>), Exception>
where
    S: AsyncRead + Unpin + Send,
{
    let (kind, mut body) = next(stream, reader).await?;
    if kind != b'R' {
        return Err(unexpected(kind));
    }
    Ok((body.i32()?, body))
}

async fn next<'a, S>(stream: &mut S, reader: &'a mut MessageReader) -> Result<(u8, Body<'a>), Exception>
where
    S: AsyncRead + Unpin + Send,
{
    let (kind, body) = reader.next(stream).await?;
    if kind == b'E' {
        return Err(ServerError::read(body)?.into_exception());
    }
    Ok((kind, body))
}

fn unexpected(kind: u8) -> Exception {
    exception!("unexpected message, kind={}", char::from(kind))
}

#[cfg(test)]
mod tests {
    use framework::exception::Exception;
    use tokio::io;

    use super::Login;
    use super::login;
    use crate::message::MessageReader;
    use crate::message::MessageWriter;

    async fn login_with(replies: &[u8]) -> Result<[u8; 8], Exception> {
        let mut stream = io::join(replies, io::sink());
        let config = Login { user: "user".to_owned(), password: "password".to_owned(), database: None, client: "test" };
        login(&mut stream, &mut MessageReader::new(), &mut MessageWriter::new(), &config).await
    }

    #[tokio::test]
    async fn trust() {
        let replies = b"R\0\0\0\x08\0\0\0\0S\0\0\0\x08a\0b\0K\0\0\0\x0c\0\0\0\x01\0\0\0\x02Z\0\0\0\x05I";
        assert_eq!(login_with(replies).await.unwrap(), [0, 0, 0, 1, 0, 0, 0, 2]);
    }

    #[tokio::test]
    async fn rejected() {
        let error = login_with(b"E\0\0\0\x1cSFATAL\0C28000\0Mno role\0\0").await.unwrap_err();
        assert_eq!(error.message, "FATAL: no role, sqlstate=28000");
    }

    #[tokio::test]
    async fn unsupported() {
        let error = login_with(b"R\0\0\0\x0c\0\0\0\x05salt").await.unwrap_err();
        assert_eq!(error.message, "unsupported authentication, type=5");
        let error = login_with(b"R\0\0\0\x0c\0\0\0\x0aX\0\0\0").await.unwrap_err();
        assert_eq!(error.message, "unsupported authentication, SCRAM-SHA-256 is required");
    }

    #[tokio::test]
    async fn server_skips_scram_proof() {
        let replies = b"R\0\0\0\x17\0\0\0\x0aSCRAM-SHA-256\0\0R\0\0\0\x08\0\0\0\0";
        assert_eq!(login_with(replies).await.unwrap_err().message, "unexpected authentication, type=0");
    }
}
