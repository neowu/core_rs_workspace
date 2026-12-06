use std::any::TypeId;
use std::fmt::Debug;
use std::sync::Arc;

use http::Method;
use http::header;
use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::api::ErrorResponse;
use crate::exception::Exception;
use crate::http::APPLICATION_JSON;
use crate::http::HttpClient;
use crate::http::HttpRequest;
use crate::http::HttpResponse;
use crate::json;
use crate::log;
use crate::string::intern;
use crate::system;
use crate::web::CLIENT;
use crate::web::REF_ID;
use crate::web::response::Response;

#[doc(hidden)] // disable auto complete, it's used by framework
#[inline]
pub fn __into_response<T>(result: Result<T, Exception>) -> Result<Response, Exception>
where
    T: Serialize + Debug + 'static,
{
    let response = result?;
    if TypeId::of::<T>() == TypeId::of::<()>() { Ok(Response::empty()) } else { Response::json(&response) }
}

pub struct ApiClient {
    http_client: Arc<HttpClient>,
    api_url: String,
}

impl ApiClient {
    #[doc(hidden)]
    #[inline]
    pub const fn __new(http_client: Arc<HttpClient>, api_url: String) -> ApiClient {
        ApiClient { http_client, api_url }
    }

    #[doc(hidden)]
    #[inline]
    pub async fn __call<Req, Res>(&self, method: Method, path: &'static str, request: Req) -> Result<Res, Exception>
    where
        Req: Serialize + Debug,
        Res: DeserializeOwned,
    {
        let mut http_request = if method == Method::GET {
            let query_string = serde_html_form::to_string(&request)?;
            let url = if query_string.is_empty() {
                format!("{}{path}", self.api_url)
            } else {
                format!("{}{path}?{query_string}", self.api_url)
            };
            HttpRequest::new(method, url)?
        } else {
            let mut http_request = HttpRequest::new(method, format!("{}{path}", self.api_url))?;
            http_request.body(json::to_json(&request)?, APPLICATION_JSON);
            http_request
        };
        link_context(&mut http_request)?;
        let response = self.http_client.execute(http_request).await?;
        parse_response(&response)
    }
}

fn link_context(http_request: &mut HttpRequest) -> Result<(), Exception> {
    if let Some(app) = system::app() {
        http_request.header(CLIENT, app)?;
    }
    if let Some(ref_id) = log::current_action_id() {
        http_request.header(REF_ID, &ref_id)?;
    }
    Ok(())
}

fn parse_response<Res>(response: &HttpResponse) -> Result<Res, Exception>
where
    Res: DeserializeOwned,
{
    let status = response.status.as_str();
    // lossy to keep the status in the error when an error body is not utf-8
    let body = String::from_utf8_lossy(&response.body);
    if response.status.is_success() {
        // empty body (204) deserializes to ()
        json::from_json(if body.is_empty() { "null" } else { &body })
    } else if let Some(content_type) = response.headers.get(header::CONTENT_TYPE)
        && content_type == APPLICATION_JSON
        && let Ok(error) = json::from_json::<ErrorResponse>(&body)
    {
        if let Some(ref code) = error.code {
            Err(exception!(
                format!("failed to call api, status={status}, error={}", error.message),
                severity = error.severity,
                code = intern(code)
            ))
        } else {
            Err(exception!(
                format!("failed to call api, status={status}, error={}", error.message),
                severity = error.severity
            ))
        }
    } else {
        Err(exception!(format!("failed to call api, status={status}, body={body}")))
    }
}
