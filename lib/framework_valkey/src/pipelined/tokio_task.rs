//! The same pipelining without an io thread or io_uring: one task per connection on the runtime of the app.

use std::io;
use std::io::ErrorKind;
use std::net;
use std::sync::Arc;
use std::time::Instant;

use tokio::io::AsyncReadExt as _;
use tokio::net::TcpStream;
use tokio::net::tcp::WriteHalf;
use tokio::sync::mpsc::UnboundedReceiver;
use tokio::task::spawn_blocking;
use tokio::time::sleep_until;

use crate::pipelined::connect::Connector;
use crate::pipelined::pipeline::Command;
use crate::pipelined::pipeline::Pipeline;

const READ_BUFFER: usize = 16 * 1024;

// ends when the client is dropped
pub(super) async fn run(connector: Arc<Connector>, mut commands: UnboundedReceiver<Command>, max_in_flight: usize) {
    let mut batch = Vec::new();
    while commands.recv_many(&mut batch, max_in_flight).await > 0 {
        let mut pipeline = Pipeline::default();
        let connector = Arc::clone(&connector);
        let connected = spawn_blocking(move || connector.connect());
        match connected.await.expect("connect does not panic") {
            Ok(stream) => {
                batch.drain(..).for_each(|command| pipeline.push(command));
                if let Err(message) = serve(stream, &mut pipeline, &mut commands, max_in_flight).await {
                    pipeline.fail(&message);
                }
            }
            Err(message) => batch.drain(..).for_each(|command| command.fail(&message)),
        }
    }
}

async fn serve(
    stream: net::TcpStream,
    pipeline: &mut Pipeline,
    commands: &mut UnboundedReceiver<Command>,
    max_in_flight: usize,
) -> Result<(), String> {
    let mut stream = open(stream).map_err(|err| failed(&err))?;
    let (mut reader, writer) = stream.split();
    let mut batch = Vec::new();
    let mut input = Vec::new();
    let mut output = Vec::new();
    let mut written = 0;
    loop {
        if written == output.len() && pipeline.has_output() {
            output.clear();
            written = 0;
            output = pipeline.take_output(output);
        }
        let blocked =
            written < output.len() && !write_rest(&writer, &output, &mut written).map_err(|err| failed(&err))?;

        input.reserve(READ_BUFFER);
        let room = max_in_flight.saturating_sub(pipeline.in_flight());
        let deadline = pipeline.deadline();
        tokio::select! {
            count = commands.recv_many(&mut batch, room), if room > 0 => {
                if count == 0 {
                    return Ok(());
                }
                batch.drain(..).for_each(|command| pipeline.push(command));
            }
            read = reader.read_buf(&mut input) => {
                if read.map_err(|err| failed(&err))? == 0 {
                    return Err("connection closed by server".to_owned());
                }
                pipeline.receive(&mut input).map_err(|err| err.message)?;
            }
            ready = writer.writable(), if blocked => ready.map_err(|err| failed(&err))?,
            () = sleep_until(deadline.unwrap_or_else(Instant::now).into()), if deadline.is_some() => {
                return Err("command timed out".to_owned());
            }
        }
    }
}

fn open(stream: net::TcpStream) -> io::Result<TcpStream> {
    stream.set_nonblocking(true)?;
    TcpStream::from_std(stream)
}

fn failed(err: &io::Error) -> String {
    format!("failed to call valkey, error={err}")
}

// true when all of buf is written
fn write_rest(stream: &WriteHalf<'_>, buf: &[u8], written: &mut usize) -> io::Result<bool> {
    while *written < buf.len() {
        match stream.try_write(&buf[*written..]) {
            Ok(count) => *written += count,
            Err(err) if err.kind() == ErrorKind::WouldBlock => return Ok(false),
            Err(err) => return Err(err),
        }
    }
    Ok(true)
}
