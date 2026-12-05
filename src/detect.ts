// Nano server detection. A nanobpmn gateway advertises itself on GET /v2/topology
// via a `nano` block carrying `falconPath`. Detecting it lets the SDK
// upgrade to the Falcon protocol transparently.

import { NanoAuthError } from "./auth.js";

export interface NanoInfo {
  engine: string;
  version?: string;
  falconPath: string;
}

const cache = new Map<string, NanoInfo | null>();

/** Strip trailing slashes for a tidy REST base. */
export function normalizeBase(url: string): string {
  return url.replace(/\/+$/, "");
}

/**
 * Probes a REST address once (cached) and returns the Nano engine info if the
 * server is a nanobpmn gateway, or null for stock Camunda 8.
 */
export async function detectNano(
  restAddress: string,
  fetchImpl: typeof fetch = fetch,
  headers: Record<string, string> = {},
): Promise<NanoInfo | null> {
  const base = normalizeBase(restAddress);
  // Scope the cache by auth context: an unauthenticated probe's 401 (cached as
  // null) must not stop a later authenticated client from detecting Nano.
  const authKey = Object.entries(headers).find(([k]) => k.toLowerCase() === "authorization")?.[1] ?? "";
  const key = `${base}\u0000${authKey}`;
  if (cache.has(key)) return cache.get(key) ?? null;
  let info: NanoInfo | null = null;
  try {
    const res = await fetchImpl(`${base}/v2/topology`, {
      headers: { accept: "application/json", ...headers },
    });
    // Only an auth error when *we* sent credentials (BEARER). For NONE/OAUTH/BASIC
    // the probe is unauthenticated, so a 401/403 from a protected stock gateway
    // just means "not detectably Nano": stay on the upstream (authenticated) REST.
    const sentAuth = Object.keys(headers).some((k) => k.toLowerCase() === "authorization");
    if (sentAuth && (res.status === 401 || res.status === 403)) {
      // Not cached: a credentials problem is not "this is not Nano".
      throw new NanoAuthError(
        `Nano gateway rejected the topology probe with ${res.status}: check CAMUNDA_AUTH_STRATEGY / CAMUNDA_BEARER_TOKEN`,
        res.status,
      );
    }
    if (res.ok) {
      const body: any = await res.json().catch(() => ({}));
      const nano = body?.nano;
      if (nano && typeof nano.falconPath === "string") {
        info = {
          engine: String(nano.engine ?? "nanobpmn"),
          version: nano.version ? String(nano.version) : undefined,
          falconPath: nano.falconPath,
        };
      }
    }
  } catch (e) {
    if (e instanceof NanoAuthError) throw e;
    info = null; // unreachable or non-Nano: stay on REST
  }
  cache.set(key, info);
  return info;
}

/** Test seam: clear the detection cache. */
export function _clearDetectionCache(): void {
  cache.clear();
}

/** Build the ws:// or wss:// falcon URL from a REST base + path. */
export function falconUrl(restAddress: string, path: string): string {
  let base = normalizeBase(restAddress);
  if (base.startsWith("https://")) base = "wss://" + base.slice("https://".length);
  else if (base.startsWith("http://")) base = "ws://" + base.slice("http://".length);
  return base + path;
}
