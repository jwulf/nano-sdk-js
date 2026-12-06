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
import { NanoJobWorker } from "./nanoWorker.js";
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
export { NanoJobWorker } from "./nanoWorker.js";
export { NanoAuthError, BearerConfigError } from "./auth.js";

/** auto: upgrade only on Nano. falcon: force. rest: never upgrade. embedded: in-process μ-nano. */
export type NanoTransport = "auto" | "falcon" | "rest" | "embedded";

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
     * this deadline and falls back to REST instead of hanging. Defaults to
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
 * a finite value: a stalled handshake must degrade to REST out of the box, not
 * hang. Generous enough not to trip a slow-but-legitimate handshake.
 */
export const DEFAULT_CONNECT_TIMEOUT_MS = 5000;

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
export function createCamundaClient(opts?: AnyOpts): ReturnType<typeof createCamundaClientBase> {
  const { token: bearerToken, upstreamOpts } = resolveBearer(opts);
  const client = createCamundaClientBase(upstreamOpts as any);
  const headers = authHeaders(bearerToken);
  const mode = resolveMode(opts);
  if (mode === "rest") return wrapRestPollDefault(client);

  // Embedded (ADR 0005): bind the in-process μ-nano host directly — no detection,
  // no socket. The host is the loopback "Nano gateway in the same process".
  if (mode === "embedded") {
    if (!opts?.embeddedHost) throw new Error("transport 'embedded' requires opts.embeddedHost");
    const transport = new EmbeddedTransport(opts.embeddedHost);
    return wrapClient(client, async () => transport as any, () => transport.close());
  }

  const restAddress = client.getConfig().restAddress;
  const base = baseFrom(restAddress);
  const submitTimeoutMs = resolveSubmitTimeoutMs(opts);
  const connectTimeoutMs = resolveConnectTimeoutMs(opts);
  // Bound on a Falcon job command's commandResult ack (outcome unknown after).
  const commandTimeoutMs = resolvePositiveInt(opts, "CAMUNDA_NANO_COMMAND_TIMEOUT_MS");
  const retryPolicy = _resolveRetryPolicy(opts);

  let transport: FalconTransport | null = null;
  let nano: NanoInfo | null | undefined; // undefined = not yet probed
  // Sticky "falcon is not reachable" flag. Once we've seen a WebSocket handshake
  // fail (e.g. a proxy blocks WS), stop retrying for this client's lifetime and
  // fall back to REST — matching the escape-hatch semantics of CAMUNDA_FORCE_REST.
  let falconDead = false;
  let warnedDead = false;
  const markDead = (err: unknown) => {
    falconDead = true;
    transport = null;
    if (!warnedDead) {
      warnedDead = true;
      // eslint-disable-next-line no-console
      console.warn(
        `[@nanobpm/sdk] Falcon transport unavailable (${redactToken(String((err as Error)?.message ?? err), bearerToken)}); ` +
          `falling back to REST. Set CAMUNDA_FORCE_REST=1 to skip Falcon detection.`,
      );
    }
  };

  const ensure = async (): Promise<FalconTransport | null> => {
    if (falconDead) return null;
    if (nano === undefined) {
      nano = mode === "falcon"
        ? { engine: "nanobpmn", falconPath: "/falcon" }
        : await detectNano(base, fetch, headers); // NanoAuthError propagates
    }
    if (!nano) return null;
    if (!transport) {
      const t = new FalconTransport(base, nano.falconPath, submitTimeoutMs, connectTimeoutMs, headers, commandTimeoutMs, retryPolicy);
      try {
        // Eagerly open the socket so a proxy-blocked WebSocket surfaces here
        // (single failure) rather than on every request.
        await t.connect();
        transport = t;
      } catch (e) {
        try { t.close(); } catch { /* ignore */ }
        // Credentials rejected: surface as an auth error, not "Falcon unavailable".
        if (e instanceof NanoAuthError) throw e;
        markDead(e);
        return null;
      }
    }
    return transport;
  };
  return wrapClient(client, ensure, () => transport?.close());
}

/** Wrap an upstream client, upgrading createProcessInstance + createJobWorker to
 *  a Nano transport (falcon or embedded) when `ensure` yields one. */
function wrapClient(
  client: ReturnType<typeof createCamundaClientBase>,
  ensure: () => Promise<{ createInstance: Function; subscribe: Function; close: Function } | null>,
  onStop?: () => void,
): ReturnType<typeof createCamundaClientBase> {
  return new Proxy(client, {
    get(target, prop, receiver) {
      if (prop === "createProcessInstance") {
        return (input: any, options?: any) => {
          return ensure().then(async (t) => {
            if (!t) return (target as any).createProcessInstance(input, options);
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
              // fall back to REST for this call.
              const msg = String((e as Error)?.message ?? e);
              if (msg.includes("falcon closed") || msg.includes("falcon connect failed")) {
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
          const w = new NanoJobWorker(null, { ...cfg, autoStart: false });
          const AUTH_FAILED = Symbol("auth-failed");
          void ensure().catch((e) => {
            // Make the failure observable through the worker API: start() rejects.
            w.failInit(e);
            // eslint-disable-next-line no-console
            console.error(`[@nanobpm/sdk] job worker could not start: ${(e as Error)?.message ?? e}`);
            return AUTH_FAILED;
          }).then(async (t) => {
            if (t === AUTH_FAILED) return;
            if (!t) { (target as any).createJobWorker(withRestPollDefault(cfg)); return; }
            w.bindTransport(t as any);
            try { await w.start(); }
            catch (e) {
              // Credentials rejected (e.g. a terminal reconnect auth failure on a
              // shared transport): surface it via start(), never mask it with a
              // silent REST fallback that would also be rejected.
              if (e instanceof NanoAuthError) {
                w.failInit(e);
                // eslint-disable-next-line no-console
                console.error(`[@nanobpm/sdk] job worker could not start: ${e.message}`);
                return;
              }
              // eslint-disable-next-line no-console
              console.warn(
                `[@nanobpm/sdk] Falcon subscribe failed (${(e as Error)?.message ?? e}); ` +
                  `falling back to REST job worker.`,
              );
              (target as any).createJobWorker(withRestPollDefault(cfg));
            }
          });
          return w as any;
        };
      }
      if (prop === "stopAllWorkers") {
        return () => { onStop?.(); return (target as any).stopAllWorkers(); };
      }
      return Reflect.get(target, prop, receiver);
    },
  });
}

export default createCamundaClient;
