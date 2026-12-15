# Runtime readings design

Code: [`lib/framework/src/runtime.rs`](../lib/framework/src/runtime.rs) ·
endpoint: [`system/diagnostic.rs`](../lib/framework/src/system/diagnostic.rs) · siblings:
[`metrics.md`](metrics.md), [`action_inflight.md`](action_inflight.md), [`thread_dump.md`](thread_dump.md),
[`http_server.md`](http_server.md)

`GET /_sys/runtime` reads cpu, memory, network and runtime usage as the request is handled, for
troubleshooting a live app. "runtime" is what the app runs in: the container, the process and the tokio runtime. It complements
`GET /_sys/stats`, which shows the app's own stats but up to 5s old: [`metrics.md`](metrics.md).

```
# cpu
container_cpu_usage=37
process_cpu_usage=35

# memory
container_mem_max=1073741824
container_mem_used=268435456

# fd
open_fds=42
max_fds=1048576

# runtime
runtime_workers=4
runtime_alive_tasks=18
runtime_global_queue_depth=0

# /proc/loadavg
0.52 0.58 0.59 1/389 12345

# /proc/self/status
Name:   demo
..
```

Computed readings come first as `key=value`, then each kernel file whole under `# <path>`:
`/proc/loadavg`, `/proc/self/status`, cgroup `cpu.pressure`, `memory.pressure`, `memory.events`,
`memory.stat`, `/proc/net/sockstat`, `/proc/net/snmp`, `/proc/net/netstat`.

## Design decisions

- **Stateless, nothing shared with the metrics collector.** Every value is read from the kernel or
  tokio per request, so a request never resets a collector window and the app pays nothing between
  requests.
- **Cpu usage is sampled inside the request**, two readings 100ms apart, percent of the cpu quota as
  in the metrics record. The request therefore takes 100ms. Process cpu time comes from
  `clock_gettime`, the clock ticks of `/proc/self/stat` (10ms) are too coarse for that window.
- **Kernel files are written whole and unparsed.** Names, units and the lines present differ
  between kernels, so picking lines or converting values breaks on the next server. The reader is a
  person or an agent troubleshooting, who finds what is useful and has the kernel documentation for
  the names. Rejected: one `key=value` per line with snake case keys and sizes in bytes.
- **Pressure (PSI) is included** because it is the kernel's own 10s / 60s / 300s average of time
  tasks stalled, so one read shows throttling and contention a usage percent hides.
- **Tokio's instantaneous gauges are shown here**, they are left out of the metrics record because a
  5s sample misses spikes: [`metrics.md`](metrics.md).

## Behaviour

- A reading whose source is missing is skipped. Off Linux that leaves process cpu usage, `max_fds`
  and the runtime; the cgroup files need cgroup v2.
- The counters of `/proc/net/snmp` and `netstat` are cumulative since the network namespace started,
  compare two requests for a rate. Interface byte counters are left out for the same reason.
- `open_fds` and `/proc/net/sockstat` cover every socket of the process / network namespace, not only the http
  server's connections.

## Known gaps

- **The Linux readings are not tested**, the e2e test runs where the developer does and asserts what
  every os provides.
