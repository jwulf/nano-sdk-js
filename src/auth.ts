// Static bearer-token auth (CAMUNDA_AUTH_STRATEGY=BEARER).
//
// Nano >= 0.16.0 requires `Authorization: Bearer <NANOBPM_API_TOKEN>` from every
// non-loopback peer — on REST, the `/v2/topology` probe and the Falcon WebSocket
// upgrade. The upstream SDK this package wraps only knows NONE | OAUTH | BASIC,
// so the BEARER strategy is resolved here: the upstream client is configured
// with strategy NONE and a fetch wrapper that injects the header, and the same
// token is handed to the detection probe and the Falcon transport.

export const BEARER = "BEARER";

/** Raised when the gateway rejects our credentials (401/403). */
export class NanoAuthError extends Error {
  constructor(message: string, readonly status?: number) {
    super(message);
    this.name = "NanoAuthError";
  }
}

/** Thrown at client construction for an invalid bearer configuration. */
export class BearerConfigError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "BearerConfigError";
  }
}

export interface BearerResolution {
  /** The static token, or null when the BEARER strategy is not in effect. */
  token: string | null;
  /** Options to hand to the upstream client (BEARER keys stripped). */
  upstreamOpts: any;
}

function nonBlank(v: unknown): string | undefined {
  if (v === undefined || v === null) return undefined;
  const s = String(v).trim();
  return s === "" ? undefined : s;
}

/**
 * Resolve the auth strategy. Config overrides win over env (`opts.env` if given,
 * else `process.env`), mirroring the upstream precedence.
 *
 * - Explicit `CAMUNDA_AUTH_STRATEGY=BEARER` requires `CAMUNDA_BEARER_TOKEN`.
 * - Implicit: strategy unset and ONLY a bearer token set (no OAuth client
 *   credentials, no Basic username/password) selects BEARER. Existing OAuth /
 *   Basic detection keeps precedence.
 */
export function resolveBearer(opts?: any): BearerResolution {
  const config: Record<string, unknown> = opts?.config ?? {};
  const env: Record<string, string | undefined> =
    opts?.env ?? (typeof process !== "undefined" ? process.env : {}) ?? {};
  const get = (k: string) => nonBlank(config[k]) ?? nonBlank(env[k]);

  const strategyRaw = get("CAMUNDA_AUTH_STRATEGY");
  const strategy = strategyRaw?.toUpperCase();
  const token = get("CAMUNDA_BEARER_TOKEN");

  let bearer = false;
  if (strategy === BEARER) {
    if (!token) {
      throw new BearerConfigError(
        "CAMUNDA_AUTH_STRATEGY=BEARER requires CAMUNDA_BEARER_TOKEN to be set (config or environment).",
      );
    }
    bearer = true;
  } else if (strategy === undefined && token) {
    const hasOAuth = !!(get("CAMUNDA_CLIENT_ID") || get("CAMUNDA_CLIENT_SECRET"));
    const hasBasic = !!(get("CAMUNDA_BASIC_AUTH_USERNAME") || get("CAMUNDA_BASIC_AUTH_PASSWORD"));
    bearer = !hasOAuth && !hasBasic;
  }

  // Never pass the token key to upstream (it does not know it, and we keep the
  // secret out of its config dumps).
  const cleanConfig = { ...config };
  delete cleanConfig.CAMUNDA_BEARER_TOKEN;
  if (!bearer) {
    return { token: null, upstreamOpts: opts ? { ...opts, config: cleanConfig } : opts };
  }
  // Overrides beat env upstream, so forcing NONE here neutralises an env
  // CAMUNDA_AUTH_STRATEGY=BEARER the upstream validator would reject.
  cleanConfig.CAMUNDA_AUTH_STRATEGY = "NONE";
  const baseFetch: typeof fetch | undefined = opts?.fetch;
  const fetchWithBearer = (input: RequestInfo | URL, init?: RequestInit) => {
    const headers = new Headers(
      init?.headers ?? (input instanceof Request ? input.headers : undefined),
    );
    headers.set("authorization", `Bearer ${token}`);
    const f = baseFetch ?? globalThis.fetch;
    return f(input, { ...init, headers });
  };
  return {
    token: token!,
    upstreamOpts: { ...(opts ?? {}), config: cleanConfig, fetch: fetchWithBearer },
  };
}

/** Headers to attach to the probe / WebSocket upgrade. */
export function authHeaders(token: string | null | undefined): Record<string, string> {
  return token ? { authorization: `Bearer ${token}` } : {};
}

/** Replace any occurrence of the token in a string (defensive log redaction). */
export function redactToken(s: string, token: string | null | undefined): string {
  return token ? s.split(token).join("***") : s;
}
