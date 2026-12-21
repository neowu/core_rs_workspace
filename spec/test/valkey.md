# Valkey e2e test

Start `valkey`, then run `cargo test -p valkey_test`. Code: [`test/valkey_test`](../../test/valkey_test).

- Each test uses keys prefixed with its name and deletes them first.
- Key: get of a missing key, set and get, binary values (CRLF, NUL, empty, 1MB), `set_if_absent`
  on an existing and a missing key, delete, expiration, `increase` from a missing key and by a
  negative increment.
- Error: connect failure returns `VALKEY_ERROR` with the url; an error reply (`increase` on text)
  returns `VALKEY_ERROR` with the server message, and the pool's single connection is reused.

Reply parsing, a broken connection (timeout, unsolicited data) and a connection closed by the
server are unit tests in `framework_valkey`, against a local socket.

The contract is specified in [valkey.md](../valkey.md).
