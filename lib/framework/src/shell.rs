use tokio::process::Command;

use crate::exception;
use crate::exception::Exception;
use crate::log;
use crate::span;

// lint: expect(unused_pub) api for other workspaces
pub async fn run(command: &str) -> Result<String, Exception> {
    let _span = span!("shell");
    let output = Command::new("sh").arg("-c").arg(command).output().await?;
    log!("status={:?}", output.status.code());
    let stdout = String::from_utf8_lossy(&output.stdout);
    log!("stdout={}", stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    log!("stderr={}", stderr);
    if output.status.success() {
        Ok(stdout.to_string())
    } else {
        Err(exception!("command failed, status={}", output.status.code().unwrap_or(-1)))
    }
}
