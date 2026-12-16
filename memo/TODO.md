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

# log
- port monitor, no need for kafka monitoring?
