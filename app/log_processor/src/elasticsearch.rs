use std::collections::HashMap;
use std::fmt::Debug;

use framework::exception;
use framework::exception::Exception;
use framework::http::APPLICATION_JSON;
use framework::http::HttpClient;
use framework::http::HttpClientConfig;
use framework::http::HttpRequest;
use framework::http::Method;
use framework::json;
use framework::log;
use framework::span;
use framework::stats;
use framework::write_str;
use serde::Deserialize;
use serde::Serialize;

pub(crate) struct Elasticsearch {
    uri: String,
    client: HttpClient,
}

impl Elasticsearch {
    pub(crate) fn new(uri: String) -> Elasticsearch {
        Elasticsearch {
            uri,
            client: HttpClient::new(HttpClientConfig {
                enable_fallback_dns_cache: true,
                ..HttpClientConfig::default()
            }),
        }
    }

    pub(crate) async fn put_index_template(&self, name: &str, template: String) -> Result<(), Exception> {
        let _span = span!("es");
        log!("put index template, name={name}");
        let uri = &self.uri;
        let mut request = HttpRequest::new(Method::PUT, format!("{uri}/_index_template/{name}"))?;
        request.body(template, APPLICATION_JSON);
        let response = self.client.execute(request).await?;
        if response.status != 200 {
            return Err(exception!(format!("failed to create index template, name={name}")));
        }
        Ok(())
    }

    pub(crate) async fn bulk_index<'a, T>(
        &self,
        index: &str,
        documents: impl IntoIterator<Item = (&'a str, T)>,
    ) -> Result<(), Exception>
    where
        T: Serialize + Debug,
    {
        let _span = span!("es");
        log!("bulk index, index={index}");
        let uri = &self.uri;
        let mut request = HttpRequest::new(Method::POST, format!("{uri}/_bulk"))?;

        let mut body = String::new();
        let mut count: usize = 0;
        for (id, doc) in documents {
            write_str!(body, r#"{{"index":{{"_index":"{index}","_id":"{id}"}}}}"#);
            body.push('\n');
            body.push_str(&json::to_json(&doc)?);
            body.push('\n');
            count += 1;
        }
        stats!(es_write_docs = count, es_write_bytes = body.len());
        request.body(body, APPLICATION_JSON);

        let response = self.client.execute(request).await?;
        if response.status != 200 {
            return Err(exception!(format!("failed to bulk index, index={index}")));
        }
        Ok(())
    }

    pub(crate) async fn state(&self) -> Result<ClusterStateResponse, Exception> {
        let _span = span!("es");
        let uri = &self.uri;
        let request = HttpRequest::new(Method::GET, format!("{uri}/_cluster/state"))?;
        let response = self.client.execute(request).await?;
        if response.status != 200 {
            return Err(exception!("failed to get state"));
        }
        json::from_json(response.text()?)
    }

    pub(crate) async fn close_index(&self, index: String) -> Result<(), Exception> {
        let _span = span!("es");
        log!("close index, index={index}");
        let uri = &self.uri;
        let request = HttpRequest::new(Method::POST, format!("{uri}/{index}/_close"))?;
        let response = self.client.execute(request).await?;
        if response.status != 200 {
            return Err(exception!(format!("failed to close index, index={index}")));
        }
        Ok(())
    }

    pub(crate) async fn delete_index(&self, index: String) -> Result<(), Exception> {
        let _span = span!("es");
        log!("delete index, index={index}");
        let uri = &self.uri;
        let request = HttpRequest::new(Method::DELETE, format!("{uri}/{index}"))?;
        let response = self.client.execute(request).await?;
        if response.status != 200 {
            return Err(exception!(format!("failed to delete index, index={index}")));
        }
        Ok(())
    }
}

#[derive(Debug, Deserialize)]
pub(crate) struct ClusterStateResponse {
    pub(crate) metadata: Metadata,
}

#[derive(Debug, Deserialize)]
pub(crate) struct Metadata {
    pub(crate) indices: HashMap<String, Index>,
}

#[derive(Debug, Deserialize)]
pub(crate) struct Index {
    pub(crate) state: IndexState,
}

#[derive(Debug, Deserialize)]
pub(crate) enum IndexState {
    #[serde(rename = "open")]
    Open,
    #[serde(rename = "close")]
    Close,
}
