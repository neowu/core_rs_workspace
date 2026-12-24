# Valkey client on io_uring

2026-12-24 · prototype: [`framework_valkey::pipelined`](../../lib/framework_valkey/src/pipelined.rs) ·
current client: [`spec/valkey.md`](../../spec/valkey.md)

Take pipelining, leave io_uring for now. Sharing one connection cuts client CPU per request to about a third under
load, and Tokio alone gives nearly all of it. io_uring gave no measurable gain over epoll in the same design, and
the io thread that comes with it doubles the latency of a lone request.

## How it works

```
callers (any task)          io thread, no future in it            connect thread, blocking
encode, push, await   ->    inbox -> Pipeline -> Backend    <-    dns, connect, HELLO 3
        ^                               |
        +------- oneshot reply ---------+
```

Read in this order:

| file | role |
|---|---|
| [`pipelined/pipeline.rs`](../../lib/framework_valkey/src/pipelined/pipeline.rs) | protocol state of one connection: commands in, bytes out, bytes in, replies out. No socket |
| [`pipelined/driver.rs`](../../lib/framework_valkey/src/pipelined/driver.rs) | the io thread: one loop, connections, deadlines, reconnect |
| [`pipelined/backend.rs`](../../lib/framework_valkey/src/pipelined/backend.rs) | what the loop needs from the kernel |
| [`pipelined/uring.rs`](../../lib/framework_valkey/src/pipelined/uring.rs) | io_uring, two `unsafe` blocks |
| [`pipelined/epoll.rs`](../../lib/framework_valkey/src/pipelined/epoll.rs) | the same interface on epoll |
| [`pipelined/tokio_task.rs`](../../lib/framework_valkey/src/pipelined/tokio_task.rs) | the same `Pipeline` in a Tokio task, no io thread |

- **How much async.** One `await`, on the reply channel. Encoding, the loop, timeouts and reconnect are plain code,
  and a blocking thread could wait on the same channel. The three transports share the client and `Pipeline`.
- **Buffers move.** `recv(buf)` and `send(buf)` take the `Vec`, an event gives it back. Until then it sits in the
  backend beside its socket, so safe code cannot touch or free memory the kernel writes to. A closed connection is
  shut down first and freed when its operations have completed, also when the client is dropped.
- **A caller that gives up** (timeout, `select!`) owns no buffer, so nothing has to be cancelled. Its reply is read
  and dropped, and the connection stays usable. The pool has to discard the connection in that case.
- **One syscall per turn.** All reads and writes of all connections are queued, then submitted and waited for with
  one `io_uring_enter`. Callers write to an eventfd only when the io thread sleeps.
- **raw `io-uring`, not compio.** compio is a runtime with its own futures, a second one beside Tokio. The client
  needs four operations, and the loop is the part worth looking at.

## Results

One 4 core VM (Xeon 2.1GHz, linux 6.18), Valkey 9.2.2 on core 0, client on cores 1 to 3, loopback, `GET` of 100
bytes, 5 interleaved runs of 2s each: median (lowest to highest).

CPU is user and system time of the client process per request, load generator included (3.1us at 20,000/s, 10.5us
at 5,000/s, not measured for closed loop).

**64 callers, as fast as they can**

| client | requests/s | p50 us | p99 us | CPU us |
|---|---|---|---|---|
| current pool, 50 connections | 209k (192 to 211) | 302 | 482 | 12.8 (12.4 to 13.1) |
| pipelined, Tokio task, 1 connection | 561k (552 to 576) | 109 | 196 | 4.0 (3.9 to 4.0) |
| pipelined, epoll thread, 1 connection | 614k (588 to 618) | 101 | 268 | 3.0 (3.0 to 3.1) |
| pipelined, io_uring thread, 1 connection | 577k (567 to 593) | 106 | 278 | 3.2 (3.1 to 3.2) |
| no pipelining, epoll thread, 50 connections | 191k (188 to 192) | 353 | 476 | 7.6 (7.5 to 7.8) |
| no pipelining, io_uring thread, 50 connections | 184k (183 to 194) | 323 | 551 | 7.8 (7.5 to 8.0) |

**20,000 requests/s from 64 callers**

| client | p50 us | p99 us | CPU us |
|---|---|---|---|
| current pool | 220 (208 to 230) | 1788 (791 to 2217) | 16.0 (15.9 to 16.1) |
| pipelined, Tokio task | 199 (172 to 257) | 1527 (468 to 3058) | 11.0 (10.6 to 11.5) |
| pipelined, epoll thread | 373 (334 to 426) | 1309 (679 to 2373) | 10.6 (10.4 to 11.0) |
| pipelined, io_uring thread | 399 (367 to 438) | 1270 (889 to 2218) | 11.1 (10.6 to 11.3) |

**5,000 requests/s from 64 callers**

| client | p50 us | p99 us | CPU us |
|---|---|---|---|
| current pool | 201 (190 to 224) | 565 (488 to 1356) | 30.3 (30.2 to 32.2) |
| pipelined, Tokio task | 215 (200 to 232) | 1767 (537 to 2265) | 29.4 (28.8 to 30.4) |
| pipelined, epoll thread | 354 (313 to 377) | 1177 (697 to 2361) | 33.8 (32.9 to 36.0) |
| pipelined, io_uring thread | 363 (348 to 411) | 1262 (1012 to 2346) | 35.1 (34.6 to 36.9) |

**1 caller, one request at a time**

| client | p50 us | CPU us |
|---|---|---|
| current pool | 35 (34 to 35) | 19.1 (18.9 to 19.4) |
| pipelined, Tokio task | 36 (36 to 37) | 20.4 (20.1 to 20.9) |
| pipelined, epoll thread | 72 (70 to 73) | 59.6 (57.1 to 60.8) |
| pipelined, io_uring thread | 70 (70 to 73) | 57.9 (57.3 to 62.5) |

What they say:

- **Pipelining is the gain.** It shows from 20,000 requests/s, and is gone at 5,000/s, where few commands overlap.
- **io_uring is not, in any row**, not even over 50 sockets, its best case here. There it does save syscalls: under
  `strace` about 0.05 `io_uring_enter` per request against 2 for epoll. CPU did not follow, so the time is likely in
  the kernel's TCP work, which both pay, and not in entering the kernel.
- **The io thread costs latency.** Every request crosses to it and back, two thread wake ups. Under load they are
  shared by a batch, for a lone request they are the larger part. Sleeping cores in a VM make them expensive.

What they cannot say:

- Valkey had its core full with the pool and near full with 50 connections, so those request rates are Valkey's
  limit. CPU per request compares the clients there.
- Loopback has no NIC, no real network latency and no packet loss. p99 at a fixed rate varies more than 6 times between
  runs, and 64 timers fire together each millisecond, so do not rank clients by it.
- This CPU needs few mitigations at kernel entry. Where a syscall costs more, io_uring saves more.
- Large values, zero copy, provided buffers and `SQPOLL` were not measured. Poll first receives and a registered
  ring fd were tried and stayed within the noise.
- An app that runs its handlers on the ring's own thread has no crossing. That is a runtime design (compio,
  thread per core, see [`thread_per_core.md`](thread_per_core.md)), and this client says nothing about it.

## What pipelining costs

- **Failures are shared.** A timeout or a broken connection fails every command in flight on it, up to
  `max_in_flight`, where the pool loses one.
- **One slow reply holds back the rest.** A 1MB value or a slow command delays all commands behind it. Blocking
  commands and `MULTI` need a connection of their own.

## Missing before real use

- Delay between connect attempts, a server that refuses connections is tried again at once while callers wait.
- A limit on queued commands. They only leave by their deadline, the pool has its checkout timeout.
- Metrics, `set_if_absent`, a graceful stop, TLS.
- `RuntimeDefault` seccomp in kubernetes blocks io_uring. The client then panics at startup, there is no fall back.
  The ring flags need linux 6.1.
- The HELLO and keepalive setup is copied from `connection.rs`, one of the two would go.

Nothing in `lib/framework` had to change. `Exception` cannot be cloned, so one connection error reaches several
callers as text, without its source.

## Next

Add pipelining to the current client with `tokio_task.rs` and `pipeline.rs`, about 200 lines without `unsafe`, for
apps with many concurrent small commands. Come back to io_uring for a workload where it removes work rather than
syscalls (large transfers with zero copy, files), or with a decision to run whole apps thread per core.

## Run it

```sh
valkey-server --port 6380 --save ""
cargo build --release -p framework_valkey --example valkey_benchmark
# client connections max_in_flight callers rate seconds
taskset -c 1-3 target/release/examples/valkey_benchmark valkey://localhost:6380 uring 1 1024 64 0 2
```

Clients are `pool`, `tokio`, `epoll`, `uring` and `none`, the cost of the load generator.
