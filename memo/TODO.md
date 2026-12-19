# framework
- think about how to add more design harness rules
- think about use LEAN lang to verify? right now seems graph query is more useful like expose structural data, just use rust to query
- review agents.md

# web
- support session / cookies, mask the session cookie and `set-cookie` by name in `MASKED_KEYS`

# nats
- add request/reply style api, Subject<Request, Response>?

# log
- port monitor, no need for kafka monitoring?

# db
- support gcloud auth on postgres

# pool
- review
- make http client use same pool?

# action
- add git commit in trace
- emit start/stop action?

# redis
- add valkey support

i plan to add valkey support, add start_container.sh under docker/valkey, so we can use for testing, 

it seems the official lib valkey glide is so heavy, i am thinking to impl it from scratch, with socket connection, so i can reuse @lib/framework/src/pool.rs , 

i don't really need cluster support, but it's nice to have if not adding much complexity , but from operations perspective on GKE, i don't think self hosting valkey cluster is right choice, so before i only keep it as single instance, if anyone uses too much ram, i would redesign app

though at this stage, many says postgres can replace valkey or redis, but i still see it provides more data structure and can be more efficient to off load from postgres

to move to other product is also option, like dragonfly, but generally
