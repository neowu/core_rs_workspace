- support session / cookies, mask the session cookie and `set-cookie` by name in `MASKED_KEYS`

- https://github.com/rkyv/rkyv, adopt zero copy?

- think about how to add more design harness rules

- think about use LEAN lang to verify? right now seems graph query is more useful like expose structural data, just use rust to query

# system
- remove use CONF env to override config, after we retire cloud run

# arch review / lint
- check if executor created, must be shutdown at end?

# nats
- add request/reply style api, Subject<Request, Response>?

# web / interceptor
remove request::extension, always prefer task_local! ?
for interceptor/controller, i can use extension, but for api e.g. test/http_test/tests/api_interceptor_test.rs:32-36, i can't access request, what's the design options i could use to support it? do you have any ideas?
