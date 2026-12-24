# Valkey e2e test

Start `valkey`, then run `cargo test -p valkey_test`. Code: [`test/valkey_test`](../../test/valkey_test).

- Each test uses keys prefixed with its name and deletes them first.
- Key: get of a missing key, set and get, binary values (CRLF, NUL, empty, 1MB), `set_if_absent`
  on an existing and a missing key, delete, expiration, `increase` from a missing key and by a
  negative increment.
- Error: connect failure returns `VALKEY_ERROR` with the url; an error reply (`increase` on text)
  returns `VALKEY_ERROR` with the server message, and the pool's single connection is reused.
- Auth: user `tester` with its password runs commands, a wrong password fails the checkout with
  `VALKEY_ERROR` and the server message as source.
- Idle connection: the server closes a connection idle for 1s, the next call drops it at checkout
  and runs on a new one.
- Pipelined prototype, each on io_uring, epoll and Tokio: the key cases with a 20MB value, 200 concurrent
  callers that each get their own replies, callers that give up mid reply, auth, and a connection the
  server closed while idle.
- Pipelined failure, against a server the test plays: refused, silent (timeout), closed mid command, a
  reply nobody waits for. A dropped client ends its io thread.

The container sets the 1s idle `timeout` and the `tester` user, see
[`docker/valkey/start_container.sh`](../../docker/valkey/start_container.sh). Tests against a live
server are here, `framework_valkey` unit tests cover only the codec. Not covered, a live server
does not produce them on request: command timeout and unsolicited data, which discard the
connection.

The contract is specified in [valkey.md](../valkey.md).
