#![cfg(target_os = "linux")]

use std::sync::Arc;
use std::time::Duration;

use framework::exception::Exception;
use framework_macro::e2e_test;
use framework_valkey::error_code;
use framework_valkey::pipelined::PipelinedConfig;
use framework_valkey::pipelined::PipelinedValkey;
use framework_valkey::pipelined::Transport;
use tokio::task::JoinSet;
use tokio::task::yield_now;
use tokio::time::sleep;

const TRANSPORTS: [Transport; 3] = [Transport::IoUring, Transport::Epoll, Transport::Tokio];

fn client(transport: Transport, connections: usize, max_in_flight: usize) -> PipelinedValkey {
    PipelinedValkey::new(PipelinedConfig {
        url: "valkey://valkey.test:6379".to_owned(),
        connections,
        max_in_flight,
        transport,
        ..PipelinedConfig::default()
    })
}

#[e2e_test]
async fn pipelined() -> Result<(), Exception> {
    for transport in TRANSPORTS {
        key(&client(transport, 1, 1024)).await?;
        // more callers than connections * max_in_flight, the rest waits for its turn
        concurrent(Arc::new(client(transport, 1, 1024))).await?;
        concurrent(Arc::new(client(transport, 3, 7))).await?;
        dropped_caller(&client(transport, 1, 1024)).await?;
        idle_connection(&client(transport, 2, 1024)).await?;
        auth(transport).await?;
    }
    Ok(())
}

async fn key(valkey: &PipelinedValkey) -> Result<(), Exception> {
    valkey.delete("pipelined_test:value").await?;
    valkey.delete("pipelined_test:counter").await?;
    assert_eq!(valkey.get("pipelined_test:value").await?, None);

    // larger than the socket buffers, written and read in parts
    for value in [b"hello".to_vec(), b"\r\n\0\xff".to_vec(), Vec::new(), vec![b'x'; 20 * 1024 * 1024]] {
        valkey.set("pipelined_test:value", &value, None).await?;
        assert!(valkey.get("pipelined_test:value").await? == Some(value));
    }

    // an error reply fails its command only
    let error = valkey.increase("pipelined_test:value", 1).await.expect_err("error reply");
    assert_eq!(error.code, Some(error_code::VALKEY_ERROR));
    assert!(error.message.ends_with("error=ERR value is not an integer or out of range"), "{}", error.message);
    assert!(valkey.delete("pipelined_test:value").await?);
    assert!(!valkey.delete("pipelined_test:value").await?);

    valkey.set("pipelined_test:value", b"expired", Some(Duration::from_millis(100))).await?;
    sleep(Duration::from_millis(200)).await;
    assert_eq!(valkey.get("pipelined_test:value").await?, None);

    assert_eq!(valkey.increase("pipelined_test:counter", 5).await?, 5);
    assert_eq!(valkey.increase("pipelined_test:counter", -7).await?, -2);
    Ok(())
}

// every caller must get its own reply, sizes differ so replies are split at every offset
async fn concurrent(valkey: Arc<PipelinedValkey>) -> Result<(), Exception> {
    let mut callers = JoinSet::new();
    for caller in 0..200_usize {
        let valkey = Arc::clone(&valkey);
        callers.spawn(async move {
            let key = format!("pipelined_test:{caller}");
            for round in 0..50 {
                let value = format!("{caller}-{round}-").repeat(1 + (caller * 7 + round) % 300);
                valkey.set(&key, value.as_bytes(), None).await?;
                assert_eq!(valkey.get(&key).await?, Some(value.into_bytes()));
            }
            valkey.delete(&key).await
        });
    }
    while let Some(result) = callers.join_next().await {
        assert!(result??);
    }
    Ok(())
}

// a caller that gives up does not break the connection for the others
async fn dropped_caller(valkey: &PipelinedValkey) -> Result<(), Exception> {
    let large = vec![b'x'; 1024 * 1024];
    valkey.set("pipelined_test:value", &large, None).await?;
    let mut dropped = 0;
    for yields in 0..300 {
        // the command is sent by the first poll, the caller gives up at various points of the reply
        tokio::select! {
            biased;
            value = valkey.get("pipelined_test:value") => assert!(value?.as_ref() == Some(&large)),
            () = yield_times(yields) => dropped += 1,
        }
        assert_eq!(valkey.get("pipelined_test:missing").await?, None);
    }
    assert!(dropped > 0);
    assert!(valkey.delete("pipelined_test:value").await?);
    Ok(())
}

async fn yield_times(count: usize) {
    for _ in 0..count {
        yield_now().await;
    }
}

// the server closes a connection idle for 1s, the client sees it and connects again for the next command
async fn idle_connection(valkey: &PipelinedValkey) -> Result<(), Exception> {
    valkey.set("pipelined_test:value", b"hello", None).await?;
    sleep(Duration::from_secs(3)).await;
    assert_eq!(valkey.get("pipelined_test:value").await?, Some(b"hello".to_vec()));
    assert!(valkey.delete("pipelined_test:value").await?);
    Ok(())
}

async fn auth(transport: Transport) -> Result<(), Exception> {
    let client = |password: &str| {
        PipelinedValkey::new(PipelinedConfig {
            url: "valkey://valkey.test:6379".to_owned(),
            user: "tester".to_owned(),
            password: password.to_owned(),
            client: env!("CARGO_PKG_NAME"),
            transport,
            ..PipelinedConfig::default()
        })
    };
    assert_eq!(client("secret").get("pipelined_test:missing").await?, None);
    let error = client("wrong").get("pipelined_test:missing").await.expect_err("error reply");
    assert_eq!(error.code, Some(error_code::VALKEY_ERROR));
    assert!(error.message.contains("WRONGPASS"), "{}", error.message);
    Ok(())
}
