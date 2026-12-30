# Valkey e2e test

Start `valkey`, then run `cargo test -p valkey_test`. Code: [`test/valkey_test`](../../test/valkey_test).

- Each test uses keys prefixed with its name and deletes them first.
- Key: get of a missing key, set and get, values with CRLF, NUL and multi byte chars, empty, 1MB,
  `set_if_absent` on an existing and a missing key, delete, expiration, `increase` from a missing key
  and by a negative increment.
- Cache: a miss runs the loader and stores json, a hit does not use it, a loader error is not cached,
  expiration, put, evict. A stale value (not json, other structure, failed validation) is loaded
  again. With valkey down, `get` returns the loaded value and `put` / `evict` do not fail.
- Error: connect failure returns `VALKEY_ERROR` with the url; an error reply (`increase` on text)
  returns `VALKEY_ERROR` with the server message, and the pool's single connection is reused.
- Connect: against a fake server. Connect is retried until the server accepts, a new connection waits while the server
  replies `LOADING`, a rejected login fails at once, and the checkout timeout bounds the retries.

Start the container by [`docker/valkey/start_container.sh`](../../docker/valkey/start_container.sh).
`framework_valkey` unit tests cover only the codec, and that it does not copy. Not covered: auth, a connection
closed by the server while idle, and command timeout and unsolicited data, which discard the connection.

The contract is specified in [valkey.md](../valkey.md).
