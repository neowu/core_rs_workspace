use async_nats::HeaderName;

// HeaderName, not &str: a &str key is validated and copied into a new HeaderName on every lookup
pub(crate) const REF_ID: HeaderName = HeaderName::from_static("ref_id");
pub(crate) const CLIENT: HeaderName = HeaderName::from_static("client");
