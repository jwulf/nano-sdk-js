// Falcon transport. One persistent WebSocket per client multiplexes:
//   * createInstance (corr-correlated CommandResult, awaitCompletion via
//     InstanceCompleted), and
//   * job subscriptions (welcome -> subscribe -> job push, replenished by
//     jobCredits; completeJob/failJob/throwError as unmetered drains).
// Mirrors the protocol implemented by the engine (server/src/falcon.rs)
// and the embedded worker SDK (server/src/console/worker_sdk.ts).
import { falconUrl } from "./detect.js";
import { NanoAuthError } from "./auth.js";
import { getWebSocket } from "./ws.js";

type Json = Record<string, unknown>;

/**
 * Sleep for `ms`, without keeping the event loop alive on its own — a pending
 * reconnect backoff must never stop the host process from exiting.
 */
function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => {
    const t = setTimeout(resolve, ms) as { unref?: () => void };
    t.unref?.();
  });
}

/** Resolved shape of an `awaitCompletion` create. */
type Completion = { processCompleted: boolean; variables: unknown; processInstanceKey: string };

/**
 * Thrown when the gateway sends a result frame that omits a field the protocol
 * requires (a `commandResult` with no `status`, an `instanceCompleted` with no
 * `processInstanceKey`). The absence of such an identity/status field always
 * signals an engine or protocol fault, so we surface it loudly here rather than
 * laundering it into a benign-looking default ("" / 0) that would pass
 * downstream checks and corrupt state (e.g. completing a job against key "").
 */
export class MalformedFrameError extends Error {
  constructor(
    readonly frameType: string,
    readonly detail: string,
    readonly frame: unknown,
  ) {
    super(`malformed Falcon '${frameType}' frame: ${detail}`);
    this.name = "MalformedFrameError";
  }
}

export interface JobFrame {
  jobKey: string;
  type: string;
  processInstanceKey: string;
  variables?: Record<string, unknown>;
  customHeaders?: Record<string, unknown>;
  retries?: number;
  [k: string]: unknown;
}

export interface Subscription {
  jobType: string;
  worker: string;
  credits: number;
  timeoutMs: number;
  fetchVariables: string[] | null;
  /**
   * Credits to (re)subscribe with — the free slots right now (max parallel jobs
   * minus jobs in flight or awaiting a command ack). Used on reconnect so the
   * server never sees more demand than the worker can actually hold.
   * Falls back to `credits` when absent.
   */
  availableCredits?: () => number;
  onJob: (job: JobFrame) => void;
}

interface Pending {
  resolve: (v: { status: number; body: unknown }) => void;
  reject: (e: unknown) => void;
}

/** A create queued behind an exhausted submission-credit window. */
interface CreditWaiter {
  /** Grant a credit (decrement + resolve the acquire). */
  grant: () => void;
  /** Abandon the wait (reject the acquire), e.g. on disconnect. */
  fail: (e: unknown) => void;
}

/**
 * Thrown by {@link FalconTransport.createInstance} when the gateway does
 * not acknowledge a create within `submitTimeoutMs`. On the Falcon protocol,
 * admission backpressure is expressed by the server withholding submission
 * credits (no `503`, no retry), so a create otherwise waits indefinitely for
 * intake capacity. This turns that stall into a typed rejection — treat it as
 * "the server is backpressured" and back off; do not tight-loop retry.
 */
export class SubmissionTimeoutError extends Error {
  constructor(readonly timeoutMs: number) {
    super(
      `create submission stalled: no gateway ack within ${timeoutMs}ms (server is applying admission backpressure)`,
    );
    this.name = "SubmissionTimeoutError";
  }
}

/**
 * Thrown by {@link FalconTransport.connect} when a WebSocket is opened but the
 * gateway does not complete the Falcon handshake (no `welcome` frame) within
 * `connectTimeoutMs`.
 *
 * Most WebSocket-hostile infrastructure (corporate proxies, HTTP-only ingress,
 * some L7 load balancers / WAFs) *rejects* the upgrade, which surfaces promptly
 * as a socket error and falls back to REST. But a proxy that *blackholes* the
 * upgrade — accepting the TCP connection and forwarding bytes while the
 * handshake never completes and no `welcome` ever arrives — would otherwise
 * leave {@link FalconTransport.connect} pending forever, hanging the first
 * request instead of degrading to REST. A bounded connect deadline turns that
 * silent stall into this typed rejection so the caller can fall back to REST.
 */
export class ConnectTimeoutError extends Error {
  constructor(readonly timeoutMs: number) {
    super(
      `falcon handshake stalled: no gateway welcome within ${timeoutMs}ms (WebSocket upgrade may be blocked or blackholed by intervening infra)`,
    );
    this.name = "ConnectTimeoutError";
  }
}

/**
 * A Falcon job command (completeJob / failJob / throwError) that Nano rejected
 * with a non-2xx `commandResult`, after the uniform job-command retry rule was
 * applied. Carries the status/body so the caller can attribute it to the job.
 */
export class JobCommandError extends Error {
  constructor(
    readonly command: string,
    readonly jobKey: string,
    readonly status: number,
    readonly body: unknown,
  ) {
    super(`falcon ${command} for job ${jobKey} rejected: ${status} ${JSON.stringify(body ?? null)}`);
    this.name = "JobCommandError";
  }
}

/**
 * The outcome of a job command is unknown: it was (or may have been) sent, but
 * no `commandResult` arrived — the link dropped, or the ack timed out. Like a
 * REST transport error after the request was sent, this is never a success.
 */
export class JobCommandOutcomeUnknownError extends Error {
  constructor(
    readonly command: string,
    readonly jobKey: string,
    readonly reason: "link-lost" | "timeout" | "not-connected",
  ) {
    super(`falcon ${command} for job ${jobKey}: outcome unknown (${reason})`);
    this.name = "JobCommandOutcomeUnknownError";
  }
}

/** Uniform job-command retry policy (mirrors the upstream SDK HTTP retry defaults). */
export interface JobCommandRetryPolicy {
  maxAttempts: number;
  baseDelayMs: number;
  maxDelayMs: number;
}

export const DEFAULT_JOB_COMMAND_RETRY: JobCommandRetryPolicy = { maxAttempts: 3, baseDelayMs: 100, maxDelayMs: 2000 };

/** Default bound (ms) on waiting for a job command's `commandResult` ack. */
export const DEFAULT_COMMAND_TIMEOUT_MS = 30_000;

/**
 * The upstream SDK's HTTP retry classifier, applied to a Falcon `commandResult`
 * status/body exactly as the REST path applies it to an HTTP response:
 * 429 and RESOURCE_EXHAUSTED backpressure (503 / 500) are retryable; anything
 * else is final.
 */
export function isRetryableCommandStatus(status: number, body: unknown): boolean {
  if (status === 429) return true;
  const b = (body && typeof body === "object" ? body : {}) as { title?: unknown; detail?: unknown };
  const exhausted = (v: unknown) => typeof v === "string" && /RESOURCE_EXHAUSTED/.test(v);
  if (status === 503) return b.title === "RESOURCE_EXHAUSTED";
  if (status === 500) return exhausted(b.title) || exhausted(b.detail);
  return false;
}

export class FalconTransport {
  private url: string;
  /** Extra HTTP headers for the WebSocket upgrade (e.g. Authorization). */
  private headers: Record<string, string>;
  private ws: WebSocket | null = null;
  private open = false;
  private corr = 0;
  private pending = new Map<number, Pending>();
  private awaits = new Map<number, { resolve: (v: Completion) => void; reject: (e: unknown) => void }>();
  private subs = new Map<string, Subscription>();
  private heartbeat: ReturnType<typeof setInterval> | null = null;
  private connectPromise: Promise<void> | null = null;
  private closed = false;
  /** True while the background reconnect loop is running (prevents overlap). */
  private reconnecting = false;
  /** Terminal auth failure seen by the background reconnect loop (token revoked/rotated). */
  private authError: NanoAuthError | null = null;
  private defaultSubmitTimeoutMs?: number;
  /**
   * Client-side bound (ms) on the Falcon handshake: how long a freshly-opened
   * WebSocket may take to deliver its `welcome` before {@link connect} rejects
   * with {@link ConnectTimeoutError}. Guards against WebSocket-hostile infra
   * that blackholes the upgrade (accepts the socket but never completes the
   * handshake). `undefined`/`0` waits indefinitely (legacy behaviour).
   */
  private connectTimeoutMs?: number;
  /**
   * Server-granted submission-credit window (seeded by `welcome`, topped up by
   * `submissionCredits`). Mirrors the engine's intake metering so creates queue
   * client-side under admission backpressure instead of flooding the gateway.
   */
  private credits = 0;
  /** Bound (ms) on a job command's ack; on expiry the outcome is unknown. */
  private commandTimeoutMs: number;
  private retryPolicy: JobCommandRetryPolicy;
  private creditWaiters: CreditWaiter[] = [];

  constructor(
    restAddress: string,
    path: string,
    defaultSubmitTimeoutMs?: number,
    connectTimeoutMs?: number,
    headers: Record<string, string> = {},
    commandTimeoutMs?: number,
    retryPolicy: JobCommandRetryPolicy = DEFAULT_JOB_COMMAND_RETRY,
  ) {
    this.commandTimeoutMs =
      commandTimeoutMs !== undefined && commandTimeoutMs > 0 ? commandTimeoutMs : DEFAULT_COMMAND_TIMEOUT_MS;
    this.retryPolicy = retryPolicy;
    this.url = falconUrl(restAddress, path);
    this.headers = headers;
    this.defaultSubmitTimeoutMs =
      defaultSubmitTimeoutMs !== undefined && defaultSubmitTimeoutMs > 0
        ? defaultSubmitTimeoutMs
        : undefined;
    this.connectTimeoutMs =
      connectTimeoutMs !== undefined && connectTimeoutMs > 0 ? connectTimeoutMs : undefined;
  }

  private nextCorr(): number {
    this.corr += 1;
    return this.corr;
  }

  /**
   * Parse the correlation id off an inbound result frame. A missing or invalid
   * `corr` cannot be routed to its waiting caller, so we drop the frame with a
   * warning rather than coercing it to 0 (which would silently target — or
   * mis-target — whatever call happens to hold corr 0).
   */
  private frameCorr(frameType: string, f: Json): number | null {
    const c = f.corr;
    if (typeof c !== "number" || !Number.isInteger(c) || c <= 0) {
      // eslint-disable-next-line no-console
      console.warn(`[@nanobpm/sdk] dropping malformed Falcon '${frameType}' frame: missing/invalid 'corr'`);
      return null;
    }
    return c;
  }

  private send(frame: Json): void {
    if (this.ws && this.open) this.ws.send(JSON.stringify(frame));
  }

  /** Terminal auth failure from the reconnect loop, if any. */
  get terminalAuthError(): NanoAuthError | null {
    return this.authError;
  }

  async connect(): Promise<void> {
    if (this.authError) throw this.authError;
    if (this.closed) throw new Error(`falcon closed: ${this.url}`);
    if (this.open) return;
    if (this.connectPromise) {
      // A connect/reconnect is already in flight. Wait for it, then verify we are
      // actually open: the shared reconnect promise also resolves when the loop
      // exits because close() was called, so callers must not proceed (e.g. into
      // acquireCredit) against a transport that never came back up.
      await this.connectPromise;
      if (this.authError) throw this.authError;
      if (!this.open) throw new Error(`falcon not connected (closed or unavailable): ${this.url}`);
      return;
    }
    // Initial connect fails fast (reject-once) so the caller sees a prompt error,
    // but we clear the shared promise on failure so a later call can retry cleanly.
    // Only *background* reconnects (after an unexpected drop) loop; see
    // {@link reconnectLoop}.
    const p = this.openSocket();
    this.connectPromise = p;
    try {
      await p;
    } catch (e) {
      if (this.connectPromise === p) this.connectPromise = null;
      throw e;
    }
  }

  /**
   * Open exactly one WebSocket and settle the returned promise once: resolve on
   * the server's `welcome`, reject if the socket errors or closes before it
   * arrives. Also wires the persistent handlers, including the unexpected-close
   * hook that drives the background reconnect loop.
   *
   * The returned promise's rejection is *owned by the caller*: the initial
   * {@link connect} surfaces it (fast first failure), while {@link reconnectLoop}
   * catches and retries it. The close handler itself never lets a failure escape
   * as an unhandled rejection — that was the crash bug this fixes.
   */
  private openSocket(): Promise<void> {
    return new Promise<void>((resolve, reject) => {
      let settled = false;
      // Whether this socket reached `welcome`. Only an *established* connection
      // dropping should start the background reconnect loop — a failed initial
      // dial rejects once (see {@link connect}) and must not spin up a hidden
      // loop the caller never asked for.
      let reachedWelcome = false;
      // Bound the handshake: if `welcome` never arrives (a blackholing proxy
      // that upgrades the socket but stalls), reject with ConnectTimeoutError so
      // the caller can fall back to REST instead of hanging forever. Cleared on
      // the first settle (either outcome).
      let connectTimer: ReturnType<typeof setTimeout> | undefined;
      const clearConnectTimer = () => {
        if (connectTimer !== undefined) {
          clearTimeout(connectTimer);
          connectTimer = undefined;
        }
      };
      const settleResolve = () => {
        reachedWelcome = true;
        clearConnectTimer();
        if (!settled) {
          settled = true;
          resolve();
        }
      };
      const settleReject = (e: unknown) => {
        clearConnectTimer();
        if (!settled) {
          settled = true;
          reject(e);
        }
      };
      const needHeaders = Object.keys(this.headers).length > 0;
      void getWebSocket(needHeaders)
        .then((WS) => {
          const ws = needHeaders
            ? new WS(this.url, undefined, { headers: this.headers })
            : new WS(this.url);
          this.ws = ws;
          // Arm the handshake deadline now that a socket exists. On expiry,
          // reject this attempt and close the socket; `reachedWelcome` stays
          // false, so the onclose handler will NOT start a background reconnect
          // (a stalled handshake is treated like a failed initial dial).
          if (this.connectTimeoutMs !== undefined) {
            connectTimer = setTimeout(() => {
              if (this.ws !== ws || settled) return;
              settleReject(new ConnectTimeoutError(this.connectTimeoutMs!));
              // De-select this socket before closing so any late frame (e.g. a
              // `welcome` that arrives between reject and the socket actually
              // closing) is ignored by `onmessage`/`onclose` (`this.ws !== ws`)
              // and cannot flip `this.open`/arm the heartbeat after connect has
              // already failed with ConnectTimeoutError.
              this.ws = null;
              try {
                ws.close(4408, "handshake timeout");
              } catch {
                /* ignore */
              }
            }, this.connectTimeoutMs);
            (connectTimer as { unref?: () => void }).unref?.();
          }
          ws.onopen = () => {};
          ws.onmessage = (ev: MessageEvent) => {
            // Ignore frames from a socket that has already been superseded by a
            // newer attempt — a stale message must not mutate current-connection
            // state (e.g. a late `welcome` flipping `open`).
            if (this.ws !== ws) return;
            let f: Json;
            try {
              f = JSON.parse(typeof ev.data === "string" ? ev.data : String(ev.data));
            } catch {
              return;
            }
            this.handle(f, settleResolve);
          };
          ws.onerror = (ev: any) => {
            if (this.ws !== ws) return;
            // `ws` reports a rejected upgrade as "Unexpected server response: 401".
            const m = /Unexpected server response: (401|403)/.exec(String(ev?.message ?? ev?.error?.message ?? ""));
            // Only a credentials failure when *we* sent Authorization (BEARER); for
            // unauthenticated clients a 401/403 upgrade keeps the REST fallback.
            const sentAuth = Object.keys(this.headers).some((k) => k.toLowerCase() === "authorization");
            if (m && sentAuth && !this.open) {
              settleReject(new NanoAuthError(
                `Nano gateway rejected the Falcon WebSocket upgrade with ${m[1]}: check CAMUNDA_AUTH_STRATEGY / CAMUNDA_BEARER_TOKEN`,
                Number(m[1]),
              ));
              return;
            }
            // A pre-`welcome` error means this attempt failed. Once we are open,
            // errors surface via `onclose`, which drives the reconnect instead.
            if (!this.open) settleReject(new Error(`falcon connect failed: ${this.url}`));
          };
          ws.onclose = () => {
            // A superseded socket (replaced by a newer attempt) may close late —
            // after the error→close gap. It must NOT reset `open`, clear credits,
            // or reject the pending work of the *current* connection. Settle only
            // its own (already-settled) attempt promise and bail.
            if (this.ws !== ws) {
              settleReject(new Error(`falcon closed before ready: ${this.url}`));
              return;
            }
            this.open = false;
            // The credit window is per-connection; a reconnect's welcome re-grants
            // a fresh one. Reset it and fail any queued creates so callers can retry
            // on the new connection rather than hang against a dead window.
            this.credits = 0;
            const waiters = this.creditWaiters;
            this.creditWaiters = [];
            for (const w of waiters) w.fail(new Error("falcon closed"));
            if (this.heartbeat) clearInterval(this.heartbeat);
            // Reject in-flight commands; subscriptions resubscribe on reconnect.
            for (const p of this.pending.values()) p.reject(new Error("falcon closed"));
            this.pending.clear();
            // Also fail any awaited completions: a dropped socket must surface as
            // a rejection, not leave the completion promise hanging forever.
            for (const a of this.awaits.values()) a.reject(new Error("falcon closed"));
            this.awaits.clear();
            // If this socket never reached `welcome`, settle the attempt as failed
            // so its awaiter (initial connect or the reconnect loop) moves on.
            settleReject(new Error(`falcon closed before ready: ${this.url}`));
            // Only recover from the drop of an *established* connection. A failed
            // initial dial already rejected once and must not start a background
            // loop; the reconnect loop drives its own retries via its while-loop,
            // so its failed attempts don't need to re-trigger here either.
            if (!this.closed && reachedWelcome) this.beginReconnect();
          };
        })
        .catch((e) => settleReject(e));
    });
  }

  /**
   * Start the background reconnect loop after an unexpected close — unless one is
   * already running or the client was explicitly closed. Publishes a shared
   * `connectPromise` so any {@link connect} awaiter during the outage latches onto
   * the in-flight reconnect instead of racing a second socket.
   */
  private beginReconnect(): void {
    if (this.reconnecting || this.closed) return;
    this.reconnecting = true;
    let settleShared!: () => void;
    this.connectPromise = new Promise<void>((res) => {
      settleShared = res;
    });
    void this.reconnectLoop(settleShared);
  }

  /**
   * Reconnect with bounded exponential backoff + jitter until the engine returns
   * (or {@link close} is called). Each attempt's failure is caught here, so a
   * transient failure while the engine is down never escapes as an unhandled
   * rejection. On success the server's `welcome` re-subscribes every active
   * worker (see {@link handle}).
   */
  private async reconnectLoop(settleShared: () => void): Promise<void> {
    let attempt = 0;
    while (!this.closed && !this.open) {
      await sleep(this.backoffDelayMs(attempt));
      attempt += 1;
      if (this.closed || this.open) break;
      try {
        await this.openSocket();
      } catch (e) {
        if (e instanceof NanoAuthError) {
          // Credentials rejected (token revoked/rotated): retrying cannot help.
          // Make it terminal so waiting and later calls reject with it instead of
          // hanging on the shared connect promise.
          this.authError = e;
          this.close();
          break;
        }
        // Transient (engine still down): back off and retry. Swallowed on purpose.
        continue;
      }
    }
    this.reconnecting = false;
    if (!this.open) this.connectPromise = null;
    settleShared();
  }

  /**
   * Full-jitter (AWS-style) exponential backoff: a uniform random delay in
   * `[0, ceiling)`, where the ceiling grows exponentially from `base` (100ms)
   * and is clamped to `cap` (2s). Full jitter spreads retries out to avoid a
   * thundering herd while still keeping a long outage retrying at a steady
   * ceiling rather than backing off forever.
   */
  private backoffDelayMs(attempt: number): number {
    const base = 100;
    const cap = 2000;
    const ceiling = Math.min(cap, base * 2 ** attempt);
    return Math.floor(Math.random() * ceiling);
  }

  private handle(f: Json, resolveConnect: () => void): void {
    switch (f.type) {
      case "welcome": {
        this.open = true;
        this.credits = Number(f.submissionCredits ?? 0);
        const hb = Number(f.heartbeatMs ?? 0);
        if (hb > 0) {
          if (this.heartbeat) clearInterval(this.heartbeat);
          this.heartbeat = setInterval(() => this.send({ type: "heartbeat" }), hb);
        }
        for (const sub of this.subs.values()) this.sendSubscribe(sub);
        this.releaseCreditWaiters();
        resolveConnect();
        break;
      }
      case "job": {
        const job = (f.job as JobFrame) ?? ({} as JobFrame);
        const sub = this.subs.get(job.type);
        if (sub) sub.onJob(job);
        break;
      }
      case "commandResult": {
        const corr = this.frameCorr("commandResult", f);
        if (corr === null) break;
        const p = this.pending.get(corr);
        if (!p) break;
        this.pending.delete(corr);
        // `status` is required: a missing status must never be read as 0 (a
        // success code below 400), which would surface an empty result as a
        // completed create.
        if (typeof f.status !== "number" || !Number.isFinite(f.status)) {
          p.reject(new MalformedFrameError("commandResult", "missing numeric 'status'", f));
          break;
        }
        // Pass the body through unchanged (no `?? null` mask): an absent body on
        // a success status is a fault the caller must see, not paper over.
        p.resolve({ status: f.status, body: f.body });
        break;
      }
      case "instanceCompleted": {
        const corr = this.frameCorr("instanceCompleted", f);
        if (corr === null) break;
        const cb = this.awaits.get(corr);
        if (!cb) break;
        this.awaits.delete(corr);
        // `processInstanceKey` is required. Tolerate a numeric key (coerce to the
        // string the protocol uses) but reject an absent/empty one rather than
        // masking it as "" — a completion with no key is a protocol violation.
        const rawKey = f.processInstanceKey;
        const key = typeof rawKey === "number" ? String(rawKey) : rawKey;
        if (typeof key !== "string" || key.length === 0) {
          cb.reject(new MalformedFrameError("instanceCompleted", "missing 'processInstanceKey'", f));
          break;
        }
        cb.resolve({
          processCompleted: Boolean(f.processCompleted),
          variables: f.variables ?? {},
          processInstanceKey: key,
        });
        break;
      }
      case "submissionCredits": {
        // Server topped up the create-side window (intake headroom returned).
        this.credits += Number(f.n ?? 0);
        this.releaseCreditWaiters();
        break;
      }
      // pressure / heartbeat: no client action needed yet.
    }
  }

  private sendSubscribe(sub: Subscription): void {
    this.send({
      type: "subscribe",
      jobType: sub.jobType,
      jobCredits: sub.availableCredits ? Math.max(0, sub.availableCredits()) : sub.credits,
      worker: sub.worker,
      timeout: sub.timeoutMs,
      fetchVariable: sub.fetchVariables,
    });
  }

  // ----- submission-credit gating ------------------------------------------

  /**
   * Take one submission credit, waiting for the gateway to replenish when the
   * window is exhausted (admission backpressure — no 503, no retry). When
   * `timeoutMs` elapses first, rejects with {@link SubmissionTimeoutError} and
   * removes the queued waiter so no credit slot leaks.
   */
  private acquireCredit(timeoutMs?: number): Promise<void> {
    if (this.credits > 0) {
      this.credits -= 1;
      return Promise.resolve();
    }
    return new Promise<void>((resolve, reject) => {
      let timer: ReturnType<typeof setTimeout> | undefined;
      const waiter: CreditWaiter = {
        grant: () => {
          if (timer !== undefined) clearTimeout(timer);
          this.credits -= 1;
          resolve();
        },
        fail: (e) => {
          if (timer !== undefined) clearTimeout(timer);
          reject(e);
        },
      };
      this.creditWaiters.push(waiter);
      if (timeoutMs !== undefined && timeoutMs > 0) {
        timer = setTimeout(() => {
          const i = this.creditWaiters.indexOf(waiter);
          if (i >= 0) this.creditWaiters.splice(i, 1);
          reject(new SubmissionTimeoutError(timeoutMs));
        }, timeoutMs);
        timer.unref?.();
      }
    });
  }

  private releaseCreditWaiters(): void {
    while (this.credits > 0 && this.creditWaiters.length > 0) {
      this.creditWaiters.shift()!.grant();
    }
  }

  /** Create a process instance over the stream. */
  async createInstance(input: {
    processDefinitionId?: string;
    processDefinitionKey?: string;
    variables?: Record<string, unknown>;
    awaitCompletion?: boolean;
    fetchVariables?: string[];
    requestTimeoutMs?: number;
    /**
     * Client-side bound (ms) on how long to wait for a submission credit before
     * rejecting with {@link SubmissionTimeoutError}. Overrides the transport-wide
     * default. Omit to wait indefinitely under backpressure. Never sent on the
     * wire — the server is unaware of it.
     */
    submitTimeoutMs?: number;
  }): Promise<{ status: number; body: unknown; completion?: { processCompleted: boolean; variables: unknown; processInstanceKey: string } }> {
    await this.connect();
    // Gate intake on the server's submission-credit window: block here (bounded
    // by submitTimeoutMs) rather than flooding the gateway with creates it has
    // not granted capacity for. Job completions stay unmetered.
    await this.acquireCredit(input.submitTimeoutMs ?? this.defaultSubmitTimeoutMs);
    const corr = this.nextCorr();
    let completionResolve: ((v: Completion) => void) | null = null;
    let completionReject: ((e: unknown) => void) | null = null;
    const completion = input.awaitCompletion
      ? new Promise<Completion>((resolve, reject) => {
          completionResolve = resolve;
          completionReject = reject;
        })
      : null;
    if (completionResolve && completionReject) {
      this.awaits.set(corr, { resolve: completionResolve, reject: completionReject });
      // If the completion waiter is rejected (command failure or socket close)
      // before we reach the `await completion` below, that rejection must not be
      // an unhandled rejection — attach a benign handler now. `await completion`
      // still throws on rejection as normal.
      completion?.catch(() => {});
    }
    let result: { status: number; body: unknown };
    try {
      result = await new Promise<{ status: number; body: unknown }>((resolve, reject) => {
        this.pending.set(corr, { resolve, reject });
        this.send({
          type: "createInstance",
          corr,
          processDefinitionId: input.processDefinitionId ?? null,
          processDefinitionKey: input.processDefinitionKey ?? null,
          variables: input.variables ?? null,
          awaitCompletion: input.awaitCompletion ?? false,
          fetchVariables: input.fetchVariables ?? null,
          requestTimeout: input.requestTimeoutMs ?? null,
        });
      });
    } catch (err) {
      // The command failed at or before ack (malformed frame, or socket close).
      // Tear down the completion waiter so it neither leaks in `this.awaits` nor
      // is left to reject on a later socket close.
      const waiter = this.awaits.get(corr);
      if (waiter) {
        this.awaits.delete(corr);
        waiter.reject(err);
      }
      throw err;
    }
    const done = completion ? await completion : undefined;
    return { ...result, completion: done };
  }

  /** Subscribe a worker; jobs arrive via sub.onJob, credits replenished by ack helpers. */
  async subscribe(sub: Subscription): Promise<void> {
    // If the transport is not yet open, connect() resolves via the `welcome`
    // handler, which already sends a subscribe frame for every active sub
    // (including this one, since we register it below). Sending again here would
    // duplicate the frame, so only send ourselves when the transport was already
    // open — where no `welcome` fires for this call.
    const wasOpen = this.open;
    this.subs.set(sub.jobType, sub);
    await this.connect();
    // If unsubscribe()/stop() ran while we awaited connect(), this sub was
    // removed and the caller no longer wants it. Sending the subscribe now would
    // make the gateway activate/push jobs the client has no handler for and would
    // silently drop (unsubscribe() only clears the local handler), causing
    // avoidable job timeouts. Only send while this sub is still the active one.
    if (this.subs.get(sub.jobType) !== sub) return;
    if (wasOpen) this.sendSubscribe(sub);
  }

  unsubscribe(jobType: string): void {
    this.subs.delete(jobType);
  }

  /**
   * Send one job command and wait for its `commandResult`. Resolves with the
   * status/body; rejects with {@link JobCommandOutcomeUnknownError} when the
   * link is down, drops, or the ack times out.
   */
  private sendJobCommand(command: string, jobKey: string, frame: Json): Promise<{ status: number; body: unknown }> {
    if (!this.ws || !this.open) {
      return Promise.reject(new JobCommandOutcomeUnknownError(command, jobKey, "not-connected"));
    }
    const corr = this.nextCorr();
    // Serialize before registering anything: a non-serializable payload (e.g.
    // circular variables) never reached Nano, so reject without leaving a
    // pending entry or timer behind.
    let payload: string;
    try {
      payload = JSON.stringify({ ...frame, corr });
    } catch (err) {
      return Promise.reject(err);
    }
    const ws = this.ws;
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        if (this.pending.get(corr) === entry) this.pending.delete(corr);
        reject(new JobCommandOutcomeUnknownError(command, jobKey, "timeout"));
      }, this.commandTimeoutMs);
      (timer as { unref?: () => void }).unref?.();
      const entry: Pending = {
        resolve: (v) => {
          clearTimeout(timer);
          resolve(v);
        },
        reject: (e) => {
          clearTimeout(timer);
          // Link loss (socket close) rejects pending with a generic error; a
          // command that may have reached Nano has an unknown outcome.
          reject(e instanceof MalformedFrameError ? e : new JobCommandOutcomeUnknownError(command, jobKey, "link-lost"));
        },
      };
      this.pending.set(corr, entry);
      try {
        ws.send(payload);
      } catch {
        clearTimeout(timer);
        if (this.pending.get(corr) === entry) this.pending.delete(corr);
        reject(new JobCommandOutcomeUnknownError(command, jobKey, "link-lost"));
      }
    });
  }

  /**
   * Run a job command to its acked outcome, applying the uniform job-command
   * retry rule (see {@link isRetryableCommandStatus}) to non-2xx results.
   * Unknown outcomes are not retried: the command may already have applied.
   */
  private async jobCommand(command: string, jobKey: string, frame: Json): Promise<void> {
    const { maxAttempts, baseDelayMs, maxDelayMs } = this.retryPolicy;
    // Snapshot the frame once: every retry of this logical command must send
    // the same data, even if the caller mutates its variables object meanwhile.
    // (A non-serializable payload rejects here, before anything is sent.)
    const snapshot = JSON.parse(JSON.stringify(frame)) as Json;
    for (let attempt = 1; ; attempt++) {
      const r = await this.sendJobCommand(command, jobKey, snapshot);
      if (r.status >= 200 && r.status < 300) return;
      if (attempt >= maxAttempts || !isRetryableCommandStatus(r.status, r.body)) {
        throw new JobCommandError(command, jobKey, r.status, r.body);
      }
      const cap = Math.min(baseDelayMs * 2 ** (attempt - 1), maxDelayMs);
      await sleep(Math.floor(Math.random() * cap));
    }
  }

  /** Complete a job; resolves only once Nano acks it with a 2xx `commandResult`. */
  completeJob(jobKey: string, variables?: Record<string, unknown>): Promise<void> {
    return this.jobCommand("completeJob", jobKey, { type: "completeJob", jobKey, variables: variables ?? null });
  }
  /** Fail a job; resolves only once Nano acks it with a 2xx `commandResult`. */
  failJob(jobKey: string, retries?: number, errorMessage?: string): Promise<void> {
    return this.jobCommand("failJob", jobKey, {
      type: "failJob",
      jobKey,
      retries: retries ?? 0,
      errorMessage: errorMessage ?? null,
    });
  }
  /** Throw a BPMN error; resolves only once Nano acks it with a 2xx `commandResult`. */
  throwError(jobKey: string, errorCode: string, errorMessage?: string): Promise<void> {
    return this.jobCommand("throwError", jobKey, { type: "throwError", jobKey, errorCode, errorMessage: errorMessage ?? null });
  }
  grantCredits(jobType: string, n: number): void {
    this.send({ type: "jobCredits", jobType, n });
  }

  close(): void {
    this.closed = true;
    if (this.heartbeat) clearInterval(this.heartbeat);
    try {
      this.ws?.close(1000, "shutdown");
    } catch {
      /* ignore */
    }
  }
}
