use std::fmt::Debug;

use async_nats::Client;
use async_nats::HeaderMap;
use async_nats::jetstream;
use async_nats::jetstream::Context;
use async_nats::jetstream::context::PublishAckFuture;
use framework::console;
use framework::exception::Exception;
use framework::json::to_json;
use framework::log;
use framework::span;
use framework::stats;
use framework::system;
use serde::Serialize;

use crate::header::CLIENT;
use crate::header::REF_ID;
use crate::subject::Subject;

pub struct Producer {
    context: Context,
}

impl Producer {
    pub fn new(client: Client) -> Producer {
        console!("create nats producer, server={}", client.server_info().server_name);
        Producer { context: jetstream::new(client) }
    }

    // let caller decide what to do with ack, whether batch wait or throw away
    pub async fn send<T>(&self, subject: &Subject<T>, message: &T) -> Result<PublishAckFuture, Exception>
    where
        T: Serialize + Debug,
    {
        let _span = span!("nats");
        let headers = link_context();
        let payload = to_json(message)?;
        let len = payload.len();
        log!("send, subject={}, payload={payload}", subject.name);
        let ack = self.context.publish_with_headers(subject.name, headers, payload.into()).await?;
        stats!(nats_write_messages = 1, nats_write_bytes = len);
        Ok(ack)
    }
}

fn link_context() -> HeaderMap {
    let mut headers = HeaderMap::new();
    if let Some(app) = system::app() {
        headers.insert(CLIENT, app);
    }
    if let Some(ref_id) = log::current_action_id() {
        headers.insert(REF_ID, ref_id.as_str());
    }
    headers
}
