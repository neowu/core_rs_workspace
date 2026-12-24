# framework
- think about how to add more design harness rules
- think about use LEAN lang to verify? right now seems graph query is more useful like expose structural data, just use rust to query
- review agents.md

# web
- support session / cookies, mask the session cookie and `set-cookie` by name in `MASKED_KEYS`
- log on client timeout / reset , maybe only result and no need trace

# nats
- add request/reply style api, Subject<Request, Response>?

# log
- port monitor, no need for kafka monitoring?

# db
- support gcloud auth on postgres

# action
- add git commit in trace
- emit start/stop action?

# redis
- add valkey support
