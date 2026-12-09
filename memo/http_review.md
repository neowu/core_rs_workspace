# HTTP server and client review

Two client fixes come first. URLs containing credentials reach request logging, and a stale pooled connection can trigger more resends than the client spec promises. The clearest server simplification is to give request dispatch one error path. All three changes fit inside the current Hyper-based design.

## 2. Give stale-connection recovery one fresh dial

The spec promises one resend on a fresh connection when a pooled sender fails before sending. In `send`, a canceled pooled send loops straight back to `checkout`. It can select another pooled sender, and an HTTP/2 sender can still have a clone in the pool. There is no one-resend limit in this loop. This also occurs with `max_attempts = 1`, since configured retries live in `execute`. [Send and checkout](../lib/framework/src/http.rs#L325) · [Client transport contract](../spec/http_client.md#transport)

Make the first send use checkout-or-connect. If a pooled send returns the unsent request, dial directly and try once more under the same deadline. Hyper’s `try_send_request` exposes the unsent request for both protocols, so the connection wrapper can distinguish a known pre-send failure from an ambiguous failure. Build the wire request for the protocol of the fresh connection. In `execute`, let the retryable 503 and transport-error branches share one backoff after their response or error has gone out of scope. Today the 503 arm holds its response body and sender across the sleep. Preserve the final 503 as a response and the existing POST retry rules. [Connection wrapper](../lib/framework/src/http/connection.rs#L19) · [Retry loop](../lib/framework/src/http.rs#L226) · [POST retry test](../test/http_test/tests/api_test.rs#L139)

## 3. Give server dispatch one error path

`process` nests request parsing, route lookup and handler execution. Both a parse failure and a handler failure log the exception and build the same error response. Keep `process` responsible for logging the incoming request, converting a dispatch error to a response once, and recording the final status and headers inside the HTTP action. A private `dispatch` returning `Result<Response, Exception>` could use `?` for parsing and the panic-protected handler call, return 404 or 405 directly for route misses, and attach route metadata on a successful SSE response. This makes it clear that even a malformed request gets a logged response. [Request dispatch](../lib/framework/src/web/server.rs#L220)

Keep the health-check fast path and boxed action in `handle`. The box has a measured future-size benefit. Keep body suppression ahead of SSE startup and start the stream after the HTTP action completes. Otherwise a HEAD request could start a producer for a body that will be discarded. [Response finalization](../lib/framework/src/web/server.rs#L179) · [Request lifetime](../spec/http_server.md#request-lifetime)

## 4. Reject an invalid SSE response as soon as the headers establish it

`sse` checks the content type by byte prefix, so it accepts `text/event-streaming` and rejects a case variant such as `Text/Event-Stream`. Once it detects an invalid response, it collects the entire body solely for logging and starts a fresh timeout. A slow or broken error body can delay or replace the more informative status and content-type error. [SSE response handling](../lib/framework/src/http.rs#L294)

Compare the media type before the first semicolon, trim whitespace, and match `text/event-stream` case-insensitively. On rejection, return the status and content type immediately. This removes the second timer and the body allocation from the error path. Cover a parameterized media type, a near-prefix mismatch, and an invalid response whose body stays open. A successful event stream should continue to outlive the header deadline.

## 5. Separate accepting connections from serving one connection

`start_with_listener` owns two lifetimes in the same loop. The listener accepts until the shutdown delay expires. Each spawned connection races its own completion against drain, then asks Hyper to finish in-flight work. Extract the per-connection task, including service creation and graceful shutdown, into a private `serve_connection` function. Keep the listener drop, drain cancellation, tracker close and wait together in the caller so their order stays visible. Keep the drop guard there too, since dropping the server future must still notify existing connections. This is a readability change and can land independently of dispatch. [Accept loop and drain](../lib/framework/src/web/server.rs#L123) · [Shutdown coverage](../test/http_test/tests/shutdown_test.rs#L38)
