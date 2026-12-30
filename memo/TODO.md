# framework
- think about how to add more design harness rules
- think about use LEAN lang to verify? right now seems graph query is more useful like expose structural data, just use rust to query
- review agents.md

# json
- our own json parser, with annotation

# web
- support session / cookies, mask the session cookie and `set-cookie` by name in `MASKED_KEYS`
- lib/framework/src/web/server.rs:165, log on client timeout / reset, by console!() or there is no useful info, client reset is logged on client side

# valkey
- add rate limit support, like setex
- add remote session support

# nats
- add request/reply style api, Subject<Request, Response>?

# log
- multiple http server / valkey, log to difference  

# db
- support gcloud auth on postgres
- retry on connection failure for all db?

# action
- add git commit in trace
- emit start/stop action?

# clickhouse
- log server side stats via x-clickhouse-summary="{\"read_rows\":\"2\",\"read_bytes\":\"40\",\"written_rows\":\"2\",\"written_bytes\":\"40\",\"total_rows_to_read\":\"0\",\"result_rows\":\"2\",\"result_bytes\":\"40\",\"elapsed_ns\":\"57046750\",\"memory_usage\":\"4197180\"}"
- now it always has http span, do i need such redundant log? or find way to omit http span?
- retry for clickhouse connection?

# contract
- make Entity / Row must not have ApiType?
