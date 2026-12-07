// @nanobpm/nano-sdk — a drop-in replacement for @camunda8/orchestration-cluster-api.
//
// It re-exports the entire upstream SDK surface, then overrides
// `createCamundaClient` (and the default export) so that, when connected to a
// Nano server, process-instance creation and job workers transparently upgrade
// to Nano's Falcon protocol. Against stock Camunda 8 it is a no-op: the
// upstream REST behaviour is used unchanged.
import {
  createCamundaClient as createCamundaClientBase,
} from "@camunda8/orchestration-cluster-api";
import { detectNano, normalizeBase, type NanoInfo } from "./detect.js";
import { FalconTransport, DEFAULT_JOB_COMMAND_RETRY, type JobCommandRetryPolicy } from "./transport.js";
import { EmbeddedTransport, type EmbeddedHost } from "./embedded.js";
import { NanoJobWorker, type ActiveTransport } from "./nanoWorker.js";
import { resolveBearer, authHeaders, redactToken, NanoAuthError } from "./auth.js";
import { withRestPollDefault, wrapRestPollDefault } from "./restPollDefault.js";

// Re-export everything else so consumers can swap the import path and nothing
// breaks.
export * from "@camunda8/orchestration-cluster-api";
export { detectNano, type NanoInfo } from "./detect.js";
export {
  FalconTransport,
  MalformedFrameError,
  SubmissionTimeoutError,
  ConnectTimeoutError,
  JobCommandError,
  JobCommandOutcomeUnknownError,
} from "./transport.js";
export { EmbeddedTransport, type EmbeddedHost, type EmbeddedJob } from "./embedded.js";
export { NanoJobWorker, type ActiveTransport } from "./nanoWorker.js";
export { NanoAuthError, BearerConfigError } from "./auth.js";

/** auto: upgrade only on Nano. falcon: force. rest: never upgrade. embedded: in-process μ-nano. */
export type NanoTransport = "auto" | "falcon" | "rest" | "embedded";

type BaseClient = ReturnType<typeof createCamundaClientBase>;
type UpstreamJobWorkerConfig = Parameters<BaseClient["createJobWorker"]>[0];
type UpstreamJobWorker = ReturnType<BaseClient["createJobWorker"]>;

/** Job worker config accepted by the Nano client: upstream config plus transport reporting. */
export type NanoClientJobWorkerConfig = UpstreamJobWorkerConfig & {
  /** Called whenever the worker's active transport changes. */
  onTransportChange?: (transport: ActiveTransport) => void;
};

/** Job worker returned by the Nano client: upstream surface plus its active transport. */
export type NanoClientJobWorker = UpstreamJobWorker & {
  /** The transport this worker currently drains jobs over. */
  readonly activeTransport: ActiveTransport;
};

/** The client returned by {@link createCamundaClient}. */
export type NanoCamundaClient = Omit<BaseClient, "createJobWorker"> & {
  createJobWorker(cfg: NanoClientJobWorkerConfig): NanoClientJobWorker;
};

type UpstreamOpts = NonNullable<Parameters<typeof createCamundaClientBase>[0]>;
type UpstreamConfig = NonNullable<UpstreamOpts extends { config?: infer C } ? C : never>;

// `config` is re-declared (not intersected) so CAMUNDA_AUTH_STRATEGY can be
// widened to include BEARER: an intersection with the upstream union would
// narrow it back to NONE | OAUTH | BASIC and reject "BEARER" at compile time.
type UpstreamAuthStrategy = UpstreamConfig extends { CAMUNDA_AUTH_STRATEGY?: infer S } ? Exclude<S, undefined> : never;
/** Auth strategies accepted by this SDK: the upstream ones plus BEARER. */
export type NanoAuthStrategy = UpstreamAuthStrategy | "BEARER";

type AnyOpts = Omit<UpstreamOpts, "config"> & {
  config?: Omit<UpstreamConfig, "CAMUNDA_AUTH_STRATEGY"> & Record<string, unknown> & {
    CAMUNDA_TRANSPORT?: NanoTransport;
    CAMUNDA_REST_ADDRESS?: string;
    CAMUNDA_NANO_SUBMIT_TIMEOUT_MS?: string | number;
    /**
     * Client-side bound (ms) on the Falcon WebSocket handshake. If the gateway
     * advertises Falcon but the socket opens without ever completing the
     * handshake (a proxy that blackholes the upgrade), the SDK gives up after
     * this deadline instead of hanging: auto mode falls back to REST and
     * re-probes Falcon later; forced Falcon retries with backoff. Defaults to
     * {@link DEFAULT_CONNECT_TIMEOUT_MS}; set `0` to wait indefinitely.
     */
    CAMUNDA_NANO_CONNECT_TIMEOUT_MS?: string | number;
    /**
     * Force plain REST even when the gateway advertises Falcon. Useful for
     * environments where WebSockets are blocked (corporate proxies etc.).
     * Accepts any truthy string (`1`, `true`, `yes`, `on`).
     */
    CAMUNDA_FORCE_REST?: string | boolean | number;
    /**
     * Auth strategy. In addition to the upstream NONE | OAUTH | BASIC, this SDK
     * supports BEARER: a static `Authorization: Bearer <CAMUNDA_BEARER_TOKEN>`
     * on every REST call, the topology probe and the Falcon upgrade. Other values fail to compile.
     */
    CAMUNDA_AUTH_STRATEGY?: NanoAuthStrategy;
    /** Static bearer token (secret) for CAMUNDA_AUTH_STRATEGY=BEARER. */
    CAMUNDA_BEARER_TOKEN?: string;
  };
  /** Embedded (ADR 0005) in-process engine host; required when transport is "embedded". */
  embeddedHost?: EmbeddedHost;
};

/**
 * The environment to read settings from: an explicit `opts.env` override when
 * supplied (exactly as the upstream SDK's config hydration does), else
 * `process.env`. Every resolver below reads through this so an override applies
 * uniformly to REST and Falcon settings.
 */
function envOf(opts?: AnyOpts): Record<string, string | undefined> {
  return (opts as any)?.env ?? (typeof process !== "undefined" ? process.env : undefined) ?? {};
}

function isTruthyEnv(v: unknown): boolean {
  if (v === undefined || v === null) return false;
  const s = String(v).trim().toLowerCase();
  return s !== "" && s !== "0" && s !== "off" && s !== "false" && s !== "no";
}

function forceRest(opts?: AnyOpts): boolean {
  const fromOpts = (opts?.config as any)?.CAMUNDA_FORCE_REST;
  const fromEnv = envOf(opts).CAMUNDA_FORCE_REST;
  return isTruthyEnv(fromOpts) || isTruthyEnv(fromEnv);
}

function resolveMode(opts?: AnyOpts): NanoTransport {
  // Explicit escape hatch for environments where WebSockets are blocked
  // (e.g. corporate proxies). Wins over CAMUNDA_TRANSPORT.
  if (forceRest(opts)) return "rest";
  const fromOpts = opts?.config?.CAMUNDA_TRANSPORT as NanoTransport | undefined;
  const fromEnv = envOf(opts).CAMUNDA_TRANSPORT as NanoTransport | undefined;
  return fromOpts ?? fromEnv ?? "auto";
}

/**
 * Default client-side submission-timeout (ms) for falcon creates, from
 * `opts.config.CAMUNDA_NANO_SUBMIT_TIMEOUT_MS` or the env var. `undefined`/`0`
 * means wait indefinitely under backpressure. A per-call `submitTimeoutMs` on
 * `createProcessInstance` input overrides this.
 */
function resolveSubmitTimeoutMs(opts?: AnyOpts): number | undefined {
  const raw =
    (opts?.config?.CAMUNDA_NANO_SUBMIT_TIMEOUT_MS as string | number | undefined) ??
    envOf(opts).CAMUNDA_NANO_SUBMIT_TIMEOUT_MS;
  const n = typeof raw === "string" ? Number(raw) : raw;
  return typeof n === "number" && Number.isFinite(n) && n > 0 ? n : undefined;
}

/**
 * Default Falcon handshake deadline (ms). Unlike the submit timeout (which
 * defaults to indefinite backpressure waiting), the connect timeout defaults to
 * a finite value: a stalled handshake must not hang. Generous enough not to trip
 * a slow-but-legitimate handshake on a saturated engine (it was 5s, which a
 * busy gateway exceeded); a timeout is retried, never treated as permanent.
 */
export const DEFAULT_CONNECT_TIMEOUT_MS = 15_000;

/**
 * Falcon handshake deadline (ms), from `opts.config.CAMUNDA_NANO_CONNECT_TIMEOUT_MS`
 * or the env var, defaulting to {@link DEFAULT_CONNECT_TIMEOUT_MS}. An explicit
 * `0` (or negative/NaN) disables the deadline — wait indefinitely for `welcome`.
 */
function resolveConnectTimeoutMs(opts?: AnyOpts): number | undefined {
  const raw =
    (opts?.config?.CAMUNDA_NANO_CONNECT_TIMEOUT_MS as string | number | undefined) ??
    envOf(opts).CAMUNDA_NANO_CONNECT_TIMEOUT_MS;
  if (raw === undefined || raw === null || raw === "") return DEFAULT_CONNECT_TIMEOUT_MS;
  const n = typeof raw === "string" ? Number(raw) : raw;
  if (!Number.isFinite(n) || n <= 0) return undefined; // explicit opt-out
  return n;
}

/** Read a positive integer config value from opts.config or the env. */
function resolvePositiveInt(opts: AnyOpts | undefined, key: string): number | undefined {
  const raw =
    (opts?.config?.[key] as string | number | undefined) ??
    envOf(opts)[key];
  if (raw === undefined || raw === null || raw === "") return undefined;
  const n = typeof raw === "string" ? Number(raw) : raw;
  return Number.isFinite(n) && n > 0 ? n : undefined;
}

/**
 * Job-command retry policy for Falcon complete/fail/throwError, from the same
 * CAMUNDA_SDK_HTTP_RETRY_* settings the REST path uses (opts.config, then
 * opts.env or process.env). Exported for tests only.
 * @internal
 */
export function _resolveRetryPolicy(opts?: AnyOpts): JobCommandRetryPolicy {
  return {
    maxAttempts: resolvePositiveInt(opts, "CAMUNDA_SDK_HTTP_RETRY_MAX_ATTEMPTS") ?? DEFAULT_JOB_COMMAND_RETRY.maxAttempts,
    baseDelayMs: resolvePositiveInt(opts, "CAMUNDA_SDK_HTTP_RETRY_BASE_DELAY_MS") ?? DEFAULT_JOB_COMMAND_RETRY.baseDelayMs,
    maxDelayMs: resolvePositiveInt(opts, "CAMUNDA_SDK_HTTP_RETRY_MAX_DELAY_MS") ?? DEFAULT_JOB_COMMAND_RETRY.maxDelayMs,
  };
}

/** restAddress is normalized by the SDK to end with /v2; strip it for base. */
function baseFrom(restAddress: string): string {
  return normalizeBase(restAddress).replace(/\/v2$/, "");
}

/**
 * Drop-in replacement for the upstream createCamundaClient. Returns the upstream
 * client wrapped in a Proxy that upgrades createProcessInstance + createJobWorker
 * to the Falcon protocol when connected to a Nano server (overridable via the
 * CAMUNDA_TRANSPORT config: "auto" | "falcon" | "rest").
 */
export function createCamundaClient(opts?: AnyOpts): NanoCamundaClient {
  const { token: bearerToken, upstreamOpts } = resolveBearer(opts);
  const client = createCamundaClientBase(upstreamOpts as any);
  const headers = authHeaders(bearerToken);
  const mode = resolveMode(opts);
  if (mode === "rest") return wrapRestPollDefault(client) as unknown as NanoCamundaClient;

  // Embedded (ADR 0005): bind the in-process μ-nano host directly — no detection,
  // no socket. The host is the loopback "Nano gateway in the same process".
  if (mode === "embedded") {
    if (!opts?.embeddedHost) throw new Error("transport 'embedded' requires opts.embeddedHost");
    const transport = new EmbeddedTransport(opts.embeddedHost);
    return wrapClient(client, async () => transport as any, { onStop: () => transport.close() });
  }

  const restAddress = client.getConfig().restAddress;
  const base = baseFrom(restAddress);
  const submitTimeoutMs = resolveSubmitTimeoutMs(opts);
  const connectTimeoutMs = resolveConnectTimeoutMs(opts);
  // Bound on a Falcon job command's commandResult ack (outcome unknown after).
  const commandTimeoutMs = resolvePositiveInt(opts, "CAMUNDA_NANO_COMMAND_TIMEOUT_MS");
  const retryPolicy = _resolveRetryPolicy(opts);

  const backoff: FalconBackoff = {
    baseDelayMs: resolvePositiveInt(opts, "CAMUNDA_NANO_FALCON_RETRY_BASE_DELAY_MS") ?? DEFAULT_FALCON_RETRY.baseDelayMs,
    maxDelayMs: resolvePositiveInt(opts, "CAMUNDA_NANO_FALCON_RETRY_MAX_DELAY_MS") ?? DEFAULT_FALCON_RETRY.maxDelayMs,
  };
  const forced = mode === "falcon";

  let transport: FalconTransport | null = null;
  let nano: NanoInfo | null | undefined; // undefined = not yet probed
  let closed = false;
  // Auto mode only: Falcon was unreachable; do not re-dial before `downUntil`.
  // Not sticky — after the cooldown (jittered exponential backoff) the next
  // ensure() re-probes, and REST-fallback workers are moved back to Falcon.
  let downUntil = 0;
  let failures = 0;
  let inflight: Promise<FalconTransport> | null = null;
  let detecting: Promise<NanoInfo | null> | null = null;
  // The transport being dialled right now (not yet `transport`), so stopping
  // the client can close a handshake still waiting for its welcome.
  let dialing: FalconTransport | null = null;
  // Aborted by stopAllWorkers(): cancels client-level connect and backoff waits.
  const clientCtl = new AbortController();
  const warn = (err: unknown, what: string) => {
    // eslint-disable-next-line no-console
    console.warn(
      `[@nanobpm/sdk] Falcon transport unavailable (${redactToken(String((err as Error)?.message ?? err), bearerToken)}); ${what}`,
    );
  };

  /**
   * One dial attempt, coalesced across concurrent callers. Failure accounting
   * (failure count, auto-mode cooldown, warning) happens here, once per shared
   * dial — never once per caller awaiting it.
   */
  const dialOnce = (): Promise<FalconTransport> => {
    if (transport) return Promise.resolve(transport);
    if (inflight) return inflight;
    inflight = (async () => {
      if (closed) throw new Error("falcon closed: client stopped");
      const t = new FalconTransport(base, nano!.falconPath, submitTimeoutMs, connectTimeoutMs, headers, commandTimeoutMs, retryPolicy);
      dialing = t;
      try {
        // Stopping the client closes `t`; also stop waiting on it right away.
        const ok = await raceAbort(t.connect().then(() => true), clientCtl.signal);
        if (!ok) throw new Error("falcon closed: client stopped");
      } catch (e) {
        if (dialing === t) dialing = null;
        try { t.close(); } catch { /* ignore */ }
        if (!(e instanceof NanoAuthError) && !forced) {
          const delay = backoffDelay(failures++, backoff);
          downUntil = Date.now() + delay;
          warn(e, `falling back to REST; re-probing Falcon in ${delay}ms. Set CAMUNDA_FORCE_REST=1 to skip Falcon detection.`);
        }
        throw e;
      }
      if (dialing === t) dialing = null;
      if (closed) { t.close(); throw new Error("falcon closed: client stopped"); }
      transport = t;
      failures = 0;
      downUntil = 0;
      return t;
    })().finally(() => { inflight = null; });
    return inflight;
  };

  // Forced Falcon: ONE shared retry loop (one backoff sequence) that every
  // waiting caller awaits. It stops once no caller is waiting any more.
  let forcedLoop: Promise<FalconTransport | null> | null = null;
  let forcedWaiters = 0;
  // Cancels the shared backoff timer once the last waiter leaves, so a
  // referenced timer never keeps a process alive after all workers stopped.
  let forcedBackoffCtl: AbortController | null = null;
  const runForcedLoop = (): Promise<FalconTransport | null> => {
    if (forcedLoop) return forcedLoop;
    forcedLoop = (async () => {
      for (;;) {
        if (closed) return null;
        try {
          return await dialOnce();
        } catch (e) {
          if (e instanceof NanoAuthError) throw e;
          if (closed) return null;
          const delay = backoffDelay(failures++, backoff);
          warn(e, `CAMUNDA_TRANSPORT=falcon: retrying in ${delay}ms (no REST fallback).`);
          if (forcedWaiters === 0) return null;
          const ctl = new AbortController();
          forcedBackoffCtl = ctl;
          // Node 18 lacks AbortSignal.any: link client close manually.
          const onClose = () => ctl.abort();
          clientCtl.signal.addEventListener("abort", onClose, { once: true });
          if (clientCtl.signal.aborted) ctl.abort();
          try {
            await sleep(delay, ctl.signal);
          } finally {
            clientCtl.signal.removeEventListener("abort", onClose);
            forcedBackoffCtl = null;
          }
          if (closed) return null;
          if (transport) return transport;
          if (forcedWaiters === 0) return null; // every waiter gave up (e.g. workers stopped)
        }
      }
    })().finally(() => { forcedLoop = null; });
    return forcedLoop;
  };

  const ensure = async (signal?: AbortSignal): Promise<FalconTransport | null> => {
    if (closed || signal?.aborted) return null;
    if (nano === undefined) {
      if (forced) nano = { engine: "nanobpmn", falconPath: "/falcon" };
      else {
        // Shared across callers; a stopped worker stops waiting on it at once.
        detecting ??= detectNano(base, fetch, headers) // NanoAuthError propagates
          .then((n) => { nano = n; return n; })
          .finally(() => { detecting = null; });
        await raceAbort(raceAbort(detecting, signal), clientCtl.signal);
        if (nano === undefined) return null; // aborted while detecting
      }
    }
    if (closed || signal?.aborted) return null;
    if (!nano) return null;
    if (transport) return transport;
    if (!forced) {
      // Auto mode: one attempt per cooldown window, then REST.
      if (Date.now() < downUntil) return null;
      try {
        // A worker stopped mid-dial must not stay pending on the handshake
        // (unbounded when connect timeouts are disabled); the dial continues
        // for any other caller sharing it.
        return await raceAbort(dialOnce(), signal);
      } catch (e) {
        if (e instanceof NanoAuthError) throw e;
        return null;
      }
    }
    // Forced Falcon: never fall back to REST. Await the shared retry loop; a
    // caller's abort (its worker stopped) releases only that caller.
    forcedWaiters += 1;
    try {
      for (;;) {
        const t = await raceAbort(raceAbort(runForcedLoop(), signal), clientCtl.signal);
        if (t || closed || signal?.aborted) return t;
        // The loop ended because it briefly had no waiters: start a fresh one.
      }
    } finally {
      forcedWaiters -= 1;
      if (forcedWaiters === 0) forcedBackoffCtl?.abort();
    }
  };
  return wrapClient(client, ensure, {
    forced,
    backoff,
    // undefined = nothing to re-probe (not a Nano gateway): stay on REST.
    nextReprobeMs: () => (nano === null ? undefined : Math.max(0, downUntil - Date.now())),
    isClosed: () => closed,
    onStop: () => {
      closed = true;
      clientCtl.abort();
      transport?.close();
      dialing?.close();
      dialing = null;
    },
  });
}

/** Backoff for Falcon connect/subscribe retries and auto-mode re-probes. */
export interface FalconBackoff {
  baseDelayMs: number;
  maxDelayMs: number;
}

/**
 * Default Falcon connect/subscribe retry backoff (overridable via
 * CAMUNDA_NANO_FALCON_RETRY_BASE_DELAY_MS / CAMUNDA_NANO_FALCON_RETRY_MAX_DELAY_MS).
 */
export const DEFAULT_FALCON_RETRY: FalconBackoff = { baseDelayMs: 500, maxDelayMs: 30_000 };

/** Exponential backoff with equal jitter, capped at maxDelayMs. @internal */
export function backoffDelay(attempt: number, b: FalconBackoff): number {
  const exp = Math.min(b.maxDelayMs, b.baseDelayMs * 2 ** Math.min(attempt, 30));
  return Math.max(1, Math.round(exp / 2 + Math.random() * (exp / 2)));
}

function sleep(ms: number, signal?: AbortSignal): Promise<void> {
  return new Promise((r) => {
    if (signal?.aborted) return r();
    const done = () => { clearTimeout(t); signal?.removeEventListener("abort", done); r(); };
    const t = setTimeout(done, ms);
    // Referenced on purpose: in forced-Falcon mode this timer may be the only
    // handle keeping a standalone worker alive during an outage. Every caller
    // passes a stop/close signal that clears it, so stop() releases the process.
    signal?.addEventListener("abort", done, { once: true });
  });
}

/** Resolve with `p`, or with null as soon as `signal` aborts (p keeps running). */
/** @internal */
export function raceAbort<T>(p: Promise<T>, signal?: AbortSignal): Promise<T | null> {
  if (!signal) return p;
  if (signal.aborted) {
    // Abandoned: keep observing p so a late rejection is never unhandled.
    p.catch(() => {});
    return Promise.resolve(null);
  }
  return new Promise<T | null>((resolve, reject) => {
    const onAbort = () => resolve(null);
    signal.addEventListener("abort", onAbort, { once: true });
    p.then(
      (v) => { signal.removeEventListener("abort", onAbort); resolve(v); },
      (e) => { signal.removeEventListener("abort", onAbort); reject(e); },
    );
  });
}

interface WrapOptions {
  /** CAMUNDA_TRANSPORT=falcon: never fall back to REST. */
  forced?: boolean;
  backoff?: FalconBackoff;
  /** Auto mode: ms until the next Falcon re-probe is allowed. */
  nextReprobeMs?: () => number | undefined;
  isClosed?: () => boolean;
  onStop?: () => void;
}

/** Proxy a REST job so every promise its methods return (complete/fail/...)
 *  is reported to `track`, even when the handler does not await it. */
function trackJobActions(job: any, track: (p: unknown) => void): any {
  if (!job || typeof job !== "object") return job;
  return new Proxy(job, {
    get(target, prop, receiver) {
      const v = Reflect.get(target, prop, receiver);
      if (typeof v !== "function") return v;
      return function (this: unknown, ...args: unknown[]) {
        const r = v.apply(this === receiver ? target : this, args);
        track(r);
        return r;
      };
    },
  });
}

/** Wrap an upstream client, upgrading createProcessInstance + createJobWorker to
 *  a Nano transport (falcon or embedded) when `ensure` yields one. */
function wrapClient(
  client: ReturnType<typeof createCamundaClientBase>,
  ensure: (signal?: AbortSignal) => Promise<{ createInstance: Function; subscribe: Function; close: Function } | null>,
  wopts: WrapOptions | (() => void) = {},
): NanoCamundaClient {
  const o: WrapOptions = typeof wopts === "function" ? { onStop: wopts } : wopts;
  const forced = o.forced ?? false;
  const backoff = o.backoff ?? DEFAULT_FALCON_RETRY;
  const isClosed = o.isClosed ?? (() => false);
  const wrappedWorkers = new Set<NanoJobWorker>();
  return new Proxy(client as unknown as NanoCamundaClient, {
    get(target, prop, receiver) {
      if (prop === "createProcessInstance") {
        return (input: any, options?: any) => {
          return ensure().then(async (t) => {
            if (!t) {
              if (forced) throw new Error("falcon closed: client stopped (CAMUNDA_TRANSPORT=falcon has no REST fallback)");
              return (target as any).createProcessInstance(input, options);
            }
            try {
              const r = await (t as any).createInstance({
                processDefinitionId: input?.processDefinitionId,
                processDefinitionKey: input?.processDefinitionKey,
                variables: input?.variables,
                awaitCompletion: input?.awaitCompletion ?? false,
                fetchVariables: input?.fetchVariables,
                submitTimeoutMs: input?.submitTimeoutMs,
              });
              if (r.status >= 400) throw new Error(`createInstance failed: ${r.status} ${JSON.stringify(r.body)}`);
              if (r.completion) {
                // The completion frame carries the authoritative key/variables;
                // spread whatever the ack body had underneath it.
                const base = r.body && typeof r.body === "object" ? r.body : {};
                return { ...base, variables: r.completion.variables, processInstanceKey: r.completion.processInstanceKey };
              }
              // No mask: a success status with a missing/non-object body is a
              // fault (the create returned no result to read a key from), so fail
              // loud here instead of returning `{}` and deferring to a cryptic
              // "missing processInstanceKey/key" downstream.
              if (!r.body || typeof r.body !== "object") {
                throw new Error(`createInstance: gateway returned success (${r.status}) with no result body`);
              }
              return r.body;
            } catch (e) {
              // A late WS failure (proxy severed the socket, reconnect denied) —
              // fall back to REST for this call (auto mode only; forced Falcon
              // surfaces the error instead).
              const msg = String((e as Error)?.message ?? e);
              if (!forced && (msg.includes("falcon closed") || msg.includes("falcon connect failed"))) {
                // eslint-disable-next-line no-console
                console.warn(`[@nanobpm/sdk] Falcon call failed (${msg}); retrying via REST.`);
                return (target as any).createProcessInstance(input, options);
              }
              throw e;
            }
          });
        };
      }
      if (prop === "createJobWorker") {
        return (cfg: any) => {
          const { onTransportChange: _ignored, ...restCfg } = cfg ?? {};
          const w = new NanoJobWorker(null, { ...cfg, autoStart: false });
          wrappedWorkers.add(w);
          // Track only live workers: a stopped/failed worker is dropped (so a
          // long-lived client does not retain replaced workers) and re-added on
          // restart so stopAllWorkers() still reaches it.
          w.setLifecycleHooks({ onStop: () => wrappedWorkers.delete(w), onStart: () => wrappedWorkers.add(w) });
          const fail = (e: unknown) => {
            // A terminal failure (e.g. NanoAuthError on a re-probe) retires the
            // worker entirely, including any REST fallback already draining.
            w.stop();
            // Make the failure observable through the worker API: start() rejects.
            w.failInit(e);
            // eslint-disable-next-line no-console
            console.error(`[@nanobpm/sdk] job worker could not start: ${(e as Error)?.message ?? e}`);
          };
          const toRest = () => {
            if (w.isStopped || w.hasRestWorker) return;
            // REST jobs count against the same maxParallelJobs slots as Falcon
            // jobs, so a promotion to Falcon while REST jobs are still running
            // subscribes with only the free slots (never exceeding the limit).
            const handler = restCfg.jobHandler;
            const tracked = typeof handler === "function"
              ? {
                  ...restCfg,
                  jobHandler: (job: any) => {
                    // Lock deadline: activation (now) + jobTimeoutMs, tightened by
                    // the broker-reported deadline when present.
                    const timeoutMs = typeof restCfg.jobTimeoutMs === "number" ? restCfg.jobTimeoutMs : 60_000;
                    let lockDeadline = Date.now() + timeoutMs;
                    const d = Number(job?.deadline);
                    if (Number.isFinite(d) && d > 0) lockDeadline = Math.min(lockDeadline, d);
                    return w.trackExternalJob((track) => handler(trackJobActions(job, track)), {
                      lockDeadline,
                      // Free the upstream worker's own slot without any command.
                      onExpired: () => job?.ignore?.(),
                    });
                  },
                }
              : restCfg;
            w.attachRestWorker((target as any).createJobWorker(withRestPollDefault(tracked)));
          };
          let attempt = 0;
          let running = false;
          let rerun = false;
          const loop = async (): Promise<void> => {
            try { await loopBody(); } finally {
              running = false;
              // A start() that landed while the loop was exiting: resume.
              if (rerun) { rerun = false; if (!w.isStopped && !isClosed()) run(); }
            }
          };
          const loopBody = async (): Promise<void> => {
            for (;;) {
              if (w.isStopped) return;
              if (isClosed()) return;
              // Re-read each iteration: a stop()+start() replaces the signal.
              const signal = w.stopSignal;
              let t: any;
              try {
                t = await ensure(signal);
              } catch (e) {
                fail(e);
                return;
              }
              if (w.isStopped) return;
              if (!t) {
                if (signal.aborted) continue; // stopped and restarted meanwhile
                if (forced || isClosed()) return;
                // Auto mode: drain over REST meanwhile, re-probe Falcon later.
                toRest();
                const next = o.nextReprobeMs?.();
                if (next === undefined) return; // nothing to re-probe (embedded / non-Nano gateway)
                await sleep(Math.max(1, next), signal);
                continue;
              }
              w.bindTransport(t);
              try {
                // Never stay pending on a subscribe once this worker is stopped.
                await raceAbort(w.startInternal(), signal);
                if (w.isStopped) return;
                // stop()+start() raced this attempt: it may have resolved without
                // subscribing, so retry with the fresh signal instead of
                // reporting "falcon" and leaving the worker idle.
                if (signal.aborted) continue;
                // Falcon subscribed: retire any REST fallback worker.
                w.attachRestWorker(null);
                w.setActiveTransport("falcon");
                return;
              } catch (e) {
                // Credentials rejected (e.g. a terminal reconnect auth failure on a
                // shared transport): surface it via start(), never mask it with a
                // REST fallback that would also be rejected.
                if (e instanceof NanoAuthError) { fail(e); return; }
                const delay = backoffDelay(attempt++, backoff);
                if (forced) {
                  // Not draining while we retry: never keep reporting a stale "falcon".
                  w.setActiveTransport("pending");
                  // eslint-disable-next-line no-console
                  console.warn(
                    `[@nanobpm/sdk] Falcon subscribe failed (${(e as Error)?.message ?? e}); ` +
                      `CAMUNDA_TRANSPORT=falcon: retrying in ${delay}ms (no REST fallback).`,
                  );
                } else {
                  // eslint-disable-next-line no-console
                  console.warn(
                    `[@nanobpm/sdk] Falcon subscribe failed (${(e as Error)?.message ?? e}); ` +
                      `falling back to REST job worker; retrying Falcon in ${delay}ms.`,
                  );
                  toRest();
                }
                await sleep(delay, w.stopSignal);
              }
            }
          };
          const run = (): void => {
            if (running) { rerun = true; return; }
            running = true;
            void loop();
          };
          // start() on a worker that has not completed Falcon promotion (no
          // bound transport, or bound but still pending/REST) resumes the
          // initializer, which retries until subscribed.
          w.setRestartHook(() => { if (!isClosed()) run(); });
          run();
          return w as any;
        };
      }
      if (prop === "stopAllWorkers") {
        return () => {
          o.onStop?.();
          // Wrapped workers are not registered upstream: stop them here so their
          // re-probe / subscribe-retry backoff sleeps are aborted promptly.
          for (const w of [...wrappedWorkers]) { try { w.stop(); } catch { /* ignore */ } }
          wrappedWorkers.clear();
          return (target as any).stopAllWorkers();
        };
      }
      return Reflect.get(target, prop, receiver);
    },
  });
}

export default createCamundaClient;
