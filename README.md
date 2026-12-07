# @nanobpm/nano-sdk

A **drop-in replacement** for [`@camunda8/orchestration-cluster-api`](https://www.npmjs.com/package/@camunda8/orchestration-cluster-api) that transparently upgrades to Nano's **falcon** protocol when connected to a [Nano](../nanobpmn) server. Against stock Camunda 8 it behaves exactly like the upstream SDK.

```diff
- import { createCamundaClient } from "@camunda8/orchestration-cluster-api";
+ import { createCamundaClient } from "@nanobpm/nano-sdk";
```

Everything else is re-exported unchanged — same types, same client, same API.

## What gets upgraded

When the client detects a Nano server, two hot paths move from REST onto a single persistent WebSocket (`/falcon`):

- **`createProcessInstance`** → `createInstance` frame, gated on the server's submission-credit window (with `awaitCompletion` resolved via `instanceCompleted`).
- **`createJobWorker`** → `subscribe` + pushed `job` frames, acked with `completeJob`/`failJob`/`throwError` and credit-replenished.

This avoids the ~125 creates/s/conn ceiling of the REST long-poll path.

## Detection & override

Detection is automatic: the SDK probes `GET /v2/topology` once and looks for the Nano `falconPath` advertisement. Control it via the `CAMUNDA_TRANSPORT` config (or env var):

| value            | behaviour                                   |
| ---------------- | ------------------------------------------- |
| `auto` (default) | falcon on Nano, REST elsewhere      |
| `falcon` | force the stream (assume Nano)              |
| `rest`           | never upgrade — pure upstream behaviour     |

```ts
const client = createCamundaClient({
  config: { CAMUNDA_REST_ADDRESS: "http://localhost:8080", CAMUNDA_TRANSPORT: "auto" },
});
```

## Authentication: static bearer token (`BEARER`)

In addition to the upstream `NONE | OAUTH | BASIC` strategies, this SDK supports
`CAMUNDA_AUTH_STRATEGY=BEARER`: a static `Authorization: Bearer <token>` header
sent on **every** request — all REST operations, the `/v2/topology` detection
probe, and the Falcon WebSocket upgrade. The token is static (no refresh).

| setting                  | description                                                        |
| ------------------------ | ------------------------------------------------------------------ |
| `CAMUNDA_AUTH_STRATEGY`  | `BEARER` (also `NONE`, `OAUTH`, `BASIC` as upstream)               |
| `CAMUNDA_BEARER_TOKEN`   | the token (secret — never logged or included in config dumps)      |

- If `CAMUNDA_AUTH_STRATEGY` is unset and only `CAMUNDA_BEARER_TOKEN` is set (no
  OAuth client credentials, no Basic username/password), `BEARER` is selected
  automatically. Existing OAuth/Basic detection keeps precedence.
- `BEARER` without a token throws a `BearerConfigError` at client construction.
- A `401`/`403` from the probe or the Falcon upgrade rejects with a
  `NanoAuthError` instead of silently falling back to REST.
- In Node the Falcon upgrade uses the `ws` package (the standard `WebSocket`
  cannot send request headers).

### Connecting to a remote Nano (>= 0.16.0)

Nano 0.16.0 is secure by default: it listens on loopback only, and binding to any
other address requires `NANOBPM_API_TOKEN`; every non-loopback request must then
present that token. Server side:

```sh
export NANOBPM_API_TOKEN="$(openssl rand -hex 32)"   # long random secret; short tokens are rejected at startup
nano ...                                              # bind to a non-loopback address
```

Client side:

```sh
export CAMUNDA_REST_ADDRESS=https://nano.example.com
export CAMUNDA_AUTH_STRATEGY=BEARER
export CAMUNDA_BEARER_TOKEN="<the same value as NANOBPM_API_TOKEN>"
```

or in code:

```ts
const client = createCamundaClient({
  config: {
    CAMUNDA_REST_ADDRESS: "https://nano.example.com",
    CAMUNDA_AUTH_STRATEGY: "BEARER",
    CAMUNDA_BEARER_TOKEN: process.env.NANOBPM_API_TOKEN,
  },
});
```

## Failing fast under backpressure (`submitTimeoutMs`)

On the Falcon protocol, admission backpressure is expressed by the server
withholding submission credits (no `503`, no retry), so a `createProcessInstance`
otherwise waits indefinitely for the gateway to ack. To fail fast instead, set a
submit timeout — per call, or client-wide via config/env:

```ts
// Client-wide default (ms); per-call submitTimeoutMs wins when both are set.
const client = createCamundaClient({
  config: { CAMUNDA_REST_ADDRESS: "http://localhost:8080", CAMUNDA_NANO_SUBMIT_TIMEOUT_MS: 2000 },
});

import { SubmissionTimeoutError } from "@nanobpm/nano-sdk";

try {
  await client.createProcessInstance({ processDefinitionId: "order", submitTimeoutMs: 500 });
} catch (err) {
  if (err instanceof SubmissionTimeoutError) {
    // Server is applying admission backpressure — back off, do NOT tight-loop retry.
  }
}
```

`submitTimeoutMs` is a **client-side** guard: the SDK gates each create on the
server's submission-credit window (queuing client-side under backpressure rather
than flooding the gateway), and this bounds how long it waits for a credit before
rejecting with `SubmissionTimeoutError`. It is never sent on the wire. On timeout
the queued create is dropped so no credit slot leaks. Omit it (the default) to
wait indefinitely.

## WebSocket-blocked infrastructure

The Falcon upgrade needs a WebSocket. Some infrastructure allows REST but not
WebSockets — corporate forward proxies, HTTP-only ingress, and some L7 load
balancers / WAFs. In **auto** mode (the default) the SDK degrades to REST
gracefully in every such case:

- **Upgrade rejected** (the common case — the proxy answers the `Upgrade` with a
  normal HTTP response): the socket errors immediately, the client logs a warning
  and routes through REST. The fallback is **not permanent**: Falcon is re-probed
  with jittered, capped exponential backoff, and job workers that fell back to
  REST move back to Falcon once it connects.
- **Upgrade blackholed** (a transparent proxy completes the WebSocket handshake
  but no `welcome` frame ever arrives — or a saturated gateway is just slow): a
  **handshake deadline** (`CAMUNDA_NANO_CONNECT_TIMEOUT_MS`, default `15000` ms)
  rejects the connect with `ConnectTimeoutError` instead of hanging the first
  request; it is retried like any other failure. Set it to `0` to wait
  indefinitely.
- **Mid-session drop** (a proxy severs an established socket): the in-flight
  `createProcessInstance` retries once over REST.

**Forced Falcon** (`CAMUNDA_TRANSPORT=falcon`) **never** falls back to REST: a
failed connect or worker subscribe is logged and retried with backoff until it
succeeds (credential rejections still fail fast). This includes
`createProcessInstance`: while the gateway is unreachable the call does not
error, it waits (with no deadline) until a connection is established or the
client is stopped. Use auto mode if you want a
REST fallback.

Retry backoff: `CAMUNDA_NANO_FALCON_RETRY_BASE_DELAY_MS` (default `500`) and
`CAMUNDA_NANO_FALCON_RETRY_MAX_DELAY_MS` (default `30000`).

Workers expose the transport they are draining over as
`worker.activeTransport` (`"pending" | "falcon" | "rest"`), and accept an
`onTransportChange(transport)` callback in their config (both are typed on the
client returned by `createCamundaClient`; workers of a `CAMUNDA_TRANSPORT=rest`
client always report `"rest"`). Concurrent callers share one connection retry
sequence; stopping a worker cancels its wait, and `start()` after `stop()`
resumes it (including a REST-fallback worker).

### Job command acknowledgement

Over Falcon, `job.complete()` / `job.fail()` / `job.error()` resolve only when
Nano acknowledges the command with its correlated `commandResult` — the same
point at which the REST path's HTTP response arrives. The job's slot (and its
credit back to the server) is freed only when the command settles: acked,
finally rejected, or timed out with an unknown outcome. `maxParallelJobs`
therefore bounds the work the worker is *tracking*. A command that timed out
has freed its slot, but Nano may still be processing it, so after repeated
timeouts on a live connection Nano can briefly hold more than
`maxParallelJobs` unacknowledged commands from this worker.

- A non-2xx result follows the SDK's job-command retry rule (429 and
  `RESOURCE_EXHAUSTED` backpressure are retried with backoff, per
  `CAMUNDA_SDK_HTTP_RETRY_*`); otherwise the promise rejects with
  `JobCommandError` (carrying `jobKey`, `status`, `body`).
- If the link drops before the ack, or no ack arrives within
  `CAMUNDA_NANO_COMMAND_TIMEOUT_MS` (default `30000` ms), the promise rejects
  with `JobCommandOutcomeUnknownError` — never success.

To skip Falcon detection entirely (no topology probe, no socket), set the escape
hatch `CAMUNDA_FORCE_REST=1` (or `CAMUNDA_TRANSPORT=rest`):

```ts
const client = createCamundaClient({
  config: { CAMUNDA_REST_ADDRESS: "http://localhost:8080", CAMUNDA_FORCE_REST: 1 },
});
```

## Build & verify

```sh
npm install
npm run build
npm run verify   # against a running Nano server on :8080
```

`upstream-ref/` holds the cloned upstream SDK source for reference; the published package is the thin wrapper in `src/`.
