// Picks a WebSocket implementation: native global (browser/Deno/Node>=22) or the
// `ws` package (Node). Kept tiny so the transport stays runtime-agnostic.
export type WSImpl = new (url: string, protocols?: any, options?: any) => WebSocket;

let cached: WSImpl | null = null;
let cachedWsPkg: WSImpl | null = null;

/**
 * @param needHeaders when true (e.g. a bearer token on the upgrade), prefer the
 * `ws` package: the browser-standard WebSocket cannot set request headers.
 */
export async function getWebSocket(needHeaders = false): Promise<WSImpl> {
  if (needHeaders) {
    if (cachedWsPkg) return cachedWsPkg;
    try {
      const mod = await import("ws");
      cachedWsPkg = (mod.default ?? mod.WebSocket) as unknown as WSImpl;
      return cachedWsPkg;
    } catch {
      throw new Error("falcon connect failed: bearer auth requires the 'ws' package (custom upgrade headers)");
    }
  }
  if (cached) return cached;
  const g = globalThis as { WebSocket?: WSImpl };
  if (typeof g.WebSocket === "function") {
    cached = g.WebSocket;
    return cached;
  }
  const mod = await import("ws");
  cached = (mod.default ?? mod.WebSocket) as unknown as WSImpl;
  return cached;
}
