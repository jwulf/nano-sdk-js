// Forced Falcon (CAMUNDA_TRANSPORT=falcon) must never fall back to REST: a
// handshake timeout or subscribe failure is retried with backoff. Auto mode may
// fall back, but must re-probe and move workers back to Falcon.
// https://github.com/jwulf/nano-sdk-js/issues/20
import { createServer, type Server } from "node:http";
import type { AddressInfo } from "node:net";

import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { WebSocket, WebSocketServer } from "ws";

import { _clearDetectionCache } from "../src/detect.js";
import { backoffDelay, createCamundaClient } from "../src/index.js";
import { NanoAuthError } from "../src/auth.js";
import { FalconTransport } from "../src/transport.js";

interface Gw {
  restAddress: string;
  wsConnections: () => number;
  subscribes: () => number;
  restActivations: () => number;
  close: () => Promise<void>;
}

/** Mock Nano gateway: the first `stallFirst` WS connections never get `welcome`. */
function startGateway(stallFirst: number, isNano = true): Promise<Gw> {
  return new Promise((resolve) => {
    let conns = 0;
    let subs = 0;
    let activations = 0;
    const http: Server = createServer((req, res) => {
      if (req.url?.endsWith("/v2/topology")) {
        res.setHeader("content-type", "application/json");
        res.end(JSON.stringify(isNano ? { nano: { engine: "nanobpmn", falconPath: "/falcon" } } : { brokers: [] }));
        return;
      }
      if (req.url?.includes("/jobs/activation")) {
        activations += 1;
        res.setHeader("content-type", "application/json");
        // Hold the long poll briefly so the REST worker doesn't spin.
        setTimeout(() => res.end(JSON.stringify({ jobs: [] })), 50);
        return;
      }
      res.statusCode = 404;
      res.end("{}");
    });
    const wss = new WebSocketServer({ server: http });
    const sockets: WebSocket[] = [];
    wss.on("connection", (ws) => {
      conns += 1;
      sockets.push(ws);
      ws.on("message", (data) => {
        try {
          if (JSON.parse(String(data)).type === "subscribe") subs += 1;
        } catch { /* ignore */ }
      });
      if (conns > stallFirst) {
        ws.send(JSON.stringify({ type: "welcome", submissionCredits: 8, heartbeatMs: 0 }));
      }
    });
    http.listen(0, "127.0.0.1", () => {
      const { port } = http.address() as AddressInfo;
      resolve({
        restAddress: `http://127.0.0.1:${port}`,
        wsConnections: () => conns,
        subscribes: () => subs,
        restActivations: () => activations,
        close: () =>
          new Promise<void>((done) => {
            for (const s of sockets) s.terminate();
            http.closeAllConnections?.();
            wss.close(() => http.close(() => done()));
          }),
      });
    });
  });
}

async function waitFor(pred: () => boolean, ms = 5000): Promise<void> {
  const end = Date.now() + ms;
  while (!pred()) {
    if (Date.now() > end) throw new Error("waitFor timed out");
    await new Promise((r) => setTimeout(r, 10));
  }
}

const cfg = (gw: Gw, transport: "falcon" | "auto") => ({
  config: {
    CAMUNDA_AUTH_STRATEGY: "NONE" as const,
    CAMUNDA_REST_ADDRESS: gw.restAddress,
    CAMUNDA_TRANSPORT: transport,
    CAMUNDA_NANO_CONNECT_TIMEOUT_MS: 60,
    CAMUNDA_NANO_FALCON_RETRY_BASE_DELAY_MS: 20,
    CAMUNDA_NANO_FALCON_RETRY_MAX_DELAY_MS: 80,
  },
});

let gw: Gw | undefined;
let client: any;
beforeEach(() => {
  _clearDetectionCache();
  vi.spyOn(console, "warn").mockImplementation(() => undefined);
});
afterEach(async () => {
  vi.restoreAllMocks();
  try { client?.stopAllWorkers(); } catch { /* ignore */ }
  client = undefined;
  await gw?.close();
  gw = undefined;
});

describe("backoffDelay", () => {
  it("is jittered, exponential and capped", () => {
    const b = { baseDelayMs: 100, maxDelayMs: 1000 };
    for (let i = 0; i < 50; i++) {
      const d0 = backoffDelay(0, b);
      expect(d0).toBeGreaterThanOrEqual(50);
      expect(d0).toBeLessThanOrEqual(100);
      const d10 = backoffDelay(10, b);
      expect(d10).toBeGreaterThanOrEqual(500);
      expect(d10).toBeLessThanOrEqual(1000);
    }
  });
});

describe("forced Falcon (CAMUNDA_TRANSPORT=falcon)", () => {
  it("retries a stalled handshake and ends up on Falcon, never activating over REST", async () => {
    gw = await startGateway(3);
    client = createCamundaClient(cfg(gw, "falcon"));
    const seen: string[] = [];
    const w = client.createJobWorker({
      jobType: "j",
      jobHandler: async () => undefined,
      onTransportChange: (t: string) => seen.push(t),
    });
    expect(w.activeTransport).toBe("pending");
    await waitFor(() => w.activeTransport === "falcon");
    expect(gw.wsConnections()).toBeGreaterThanOrEqual(4);
    await waitFor(() => gw!.subscribes() >= 1);
    expect(seen).toEqual(["falcon"]);
    await new Promise((r) => setTimeout(r, 150));
    expect(gw.restActivations()).toBe(0);
  });

  it("retries a failed subscribe without creating a REST worker", async () => {
    gw = await startGateway(0);
    const orig = FalconTransport.prototype.subscribe;
    let calls = 0;
    vi.spyOn(FalconTransport.prototype, "subscribe").mockImplementation(function (this: FalconTransport, sub) {
      calls += 1;
      if (calls <= 2) return Promise.reject(new Error("subscribe boom"));
      return orig.call(this, sub);
    });
    client = createCamundaClient(cfg(gw, "falcon"));
    const w = client.createJobWorker({ jobType: "j", jobHandler: async () => undefined });
    await waitFor(() => w.activeTransport === "falcon");
    expect(calls).toBe(3);
    await new Promise((r) => setTimeout(r, 150));
    expect(gw.restActivations()).toBe(0);
  });
});

describe("auto mode", () => {
  it("falls back to REST on a transient failure, then returns to Falcon after the re-probe", async () => {
    gw = await startGateway(1);
    client = createCamundaClient(cfg(gw, "auto"));
    const seen: string[] = [];
    const w = client.createJobWorker({
      jobType: "j",
      jobHandler: async () => undefined,
      onTransportChange: (t: string) => seen.push(t),
    });
    await waitFor(() => w.activeTransport === "falcon");
    expect(seen).toEqual(["rest", "falcon"]);
    await waitFor(() => gw!.subscribes() >= 1);
    // The REST fallback worker was retired: activations stop growing.
    await new Promise((r) => setTimeout(r, 120));
    const n = gw.restActivations();
    await new Promise((r) => setTimeout(r, 200));
    expect(gw.restActivations()).toBe(n);
  });

  it("stays on REST without busy-looping against a non-Nano gateway", async () => {
    gw = await startGateway(0, false);
    client = createCamundaClient(cfg(gw, "auto"));
    const timer = vi.spyOn(globalThis, "setTimeout");
    const w = client.createJobWorker({ jobType: "j", jobHandler: async () => undefined });
    await waitFor(() => w.activeTransport === "rest");
    await new Promise((r) => setTimeout(r, 200));
    // A run() loop re-checking every 1ms would schedule ~200 1ms timers.
    const oneMs = timer.mock.calls.filter((c) => c[1] === 1).length;
    expect(oneMs).toBeLessThan(5);
    expect(gw.wsConnections()).toBe(0);
  });
});

describe("shared retry and worker lifecycle", () => {
  const dialWarnings = () =>
    (console.warn as any).mock.calls.filter((c: unknown[]) => String(c[0]).includes("Falcon transport unavailable")).length;

  it("forced mode: concurrent workers share one backoff sequence per failed dial", async () => {
    gw = await startGateway(2);
    client = createCamundaClient(cfg(gw, "falcon"));
    const ws = Array.from({ length: 8 }, (_, i) =>
      client.createJobWorker({ jobType: `j${i}`, jobHandler: async () => undefined }));
    await waitFor(() => ws.every((w) => w.activeTransport === "falcon"));
    // Two stalled dials -> two failures/backoffs, not two per worker.
    expect(gw.wsConnections()).toBe(3);
    expect(dialWarnings()).toBe(2);
  });

  it("auto mode: a coalesced failed dial is counted once", async () => {
    gw = await startGateway(1);
    client = createCamundaClient(cfg(gw, "auto"));
    const ws = Array.from({ length: 8 }, (_, i) =>
      client.createJobWorker({ jobType: `j${i}`, jobHandler: async () => undefined }));
    await waitFor(() => ws.every((w) => w.activeTransport === "falcon"));
    expect(dialWarnings()).toBe(1);
  });

  it("stopping a worker cancels its forced-mode connection retries", async () => {
    gw = await startGateway(1_000_000);
    client = createCamundaClient(cfg(gw, "falcon"));
    const w = client.createJobWorker({ jobType: "j", jobHandler: async () => undefined });
    await waitFor(() => gw!.wsConnections() >= 2);
    w.stop();
    await new Promise((r) => setTimeout(r, 250));
    const n = gw.wsConnections();
    await new Promise((r) => setTimeout(r, 300));
    expect(gw.wsConnections()).toBe(n);
  });

  it("a terminal auth error on re-probe retires the REST fallback worker", async () => {
    gw = await startGateway(0);
    vi.spyOn(console, "error").mockImplementation(() => undefined);
    let calls = 0;
    vi.spyOn(FalconTransport.prototype, "connect").mockImplementation(async () => {
      calls += 1;
      if (calls === 1) throw new Error("falcon connect failed: boom");
      throw new NanoAuthError("rejected", 401);
    });
    client = createCamundaClient(cfg(gw, "auto"));
    const w = client.createJobWorker({ jobType: "j", jobHandler: async () => undefined });
    await waitFor(() => calls >= 2);
    await waitFor(() => w.isStopped);
    expect(w.hasRestWorker).toBe(false);
    await expect(w.start()).rejects.toBeInstanceOf(NanoAuthError);
    await new Promise((r) => setTimeout(r, 150));
    const n = gw.restActivations();
    await new Promise((r) => setTimeout(r, 200));
    expect(gw.restActivations()).toBe(n);
  });

  it("restarting a REST-fallback worker on a non-Nano gateway resumes REST draining", async () => {
    gw = await startGateway(0, false);
    client = createCamundaClient(cfg(gw, "auto"));
    const w = client.createJobWorker({ jobType: "j", jobHandler: async () => undefined });
    await waitFor(() => w.activeTransport === "rest" && gw!.restActivations() >= 1);
    w.stop();
    expect(w.hasRestWorker).toBe(false);
    await w.start();
    await waitFor(() => w.hasRestWorker);
    const n = gw.restActivations();
    await waitFor(() => gw!.restActivations() > n);
  });
});

describe("round-3 review fixes", () => {
  it("stopAllWorkers() rejects a forced createProcessInstance stuck in the handshake", async () => {
    gw = await startGateway(1_000_000);
    client = createCamundaClient({ config: { ...cfg(gw, "falcon").config, CAMUNDA_NANO_CONNECT_TIMEOUT_MS: 60_000 } });
    const p = client.createProcessInstance({ processDefinitionId: "p" });
    const settled = p.then(() => "resolved", (e: Error) => e.message);
    await waitFor(() => gw!.wsConnections() >= 1);
    client.stopAllWorkers();
    const r = await Promise.race([settled, new Promise((res) => setTimeout(() => res("pending"), 1000))]);
    expect(r).toMatch(/client stopped/);
  });

  it("stopAllWorkers() cancels the forced retry backoff", async () => {
    gw = await startGateway(1_000_000);
    client = createCamundaClient({
      config: { ...cfg(gw, "falcon").config, CAMUNDA_NANO_FALCON_RETRY_BASE_DELAY_MS: 60_000, CAMUNDA_NANO_FALCON_RETRY_MAX_DELAY_MS: 60_000 },
    });
    const p = client.createProcessInstance({ processDefinitionId: "p" });
    const settled = p.then(() => "resolved", (e: Error) => e.message);
    await waitFor(() => gw!.wsConnections() >= 1);
    await new Promise((r) => setTimeout(r, 150)); // past the 60ms handshake timeout, into backoff
    client.stopAllWorkers();
    const r = await Promise.race([settled, new Promise((res) => setTimeout(() => res("pending"), 1000))]);
    expect(r).toMatch(/client stopped/);
  });

  it("restarting a worker stopped during subscribe backoff keeps retrying until on Falcon", async () => {
    gw = await startGateway(0);
    let calls = 0;
    const orig = FalconTransport.prototype.subscribe;
    vi.spyOn(FalconTransport.prototype, "subscribe").mockImplementation(function (this: any, ...a: any[]) {
      calls += 1;
      if (calls <= 2) return Promise.reject(new Error("subscribe boom"));
      return (orig as any).apply(this, a);
    });
    client = createCamundaClient({
      config: { ...cfg(gw, "falcon").config, CAMUNDA_NANO_FALCON_RETRY_BASE_DELAY_MS: 5_000, CAMUNDA_NANO_FALCON_RETRY_MAX_DELAY_MS: 5_000 },
    });
    const w = client.createJobWorker({ jobType: "j", jobHandler: async () => undefined });
    await waitFor(() => calls >= 1);
    w.stop();
    await new Promise((r) => setTimeout(r, 30));
    await w.start();
    // The restart re-enters the initializer (not a single subscribe attempt).
    await waitFor(() => calls >= 2);
    w.stop();
    await new Promise((r) => setTimeout(r, 30));
    await w.start();
    await waitFor(() => w.activeTransport === "falcon");
  });

  it("restarting a worker that was on Falcon retries a failed resubscribe instead of idling as falcon", async () => {
    gw = await startGateway(0);
    client = createCamundaClient(cfg(gw, "falcon"));
    const w = client.createJobWorker({ jobType: "j", jobHandler: async () => undefined });
    await waitFor(() => w.activeTransport === "falcon");
    let calls = 0;
    const orig = FalconTransport.prototype.subscribe;
    vi.spyOn(FalconTransport.prototype, "subscribe").mockImplementation(function (this: any, ...a: any[]) {
      calls += 1;
      if (calls <= 2) return Promise.reject(new Error("subscribe boom"));
      return (orig as any).apply(this, a);
    });
    w.stop();
    await w.start();
    await waitFor(() => calls >= 1);
    // A failed resubscribe must not leave it reporting "falcon" while idle.
    await waitFor(() => calls >= 3);
    await waitFor(() => w.activeTransport === "falcon");
  });

  it("restarting an auto-mode worker that was on Falcon falls back to REST when resubscribe fails", async () => {
    gw = await startGateway(0);
    client = createCamundaClient(cfg(gw, "auto"));
    const w = client.createJobWorker({ jobType: "j", jobHandler: async () => undefined });
    await waitFor(() => w.activeTransport === "falcon");
    vi.spyOn(FalconTransport.prototype, "subscribe").mockImplementation(() => Promise.reject(new Error("boom")));
    w.stop();
    await w.start();
    await waitFor(() => w.activeTransport === "rest");
    await waitFor(() => gw!.restActivations() >= 1);
  });

  it("auto mode: a worker stopped during a never-settling subscribe restarts onto Falcon", async () => {
    gw = await startGateway(0);
    let calls = 0;
    const orig = FalconTransport.prototype.subscribe;
    vi.spyOn(FalconTransport.prototype, "subscribe").mockImplementation(function (this: any, ...a: any[]) {
      calls += 1;
      if (calls === 1) return new Promise<void>(() => undefined); // hangs forever
      return (orig as any).apply(this, a);
    });
    client = createCamundaClient(cfg(gw, "auto"));
    const w = client.createJobWorker({ jobType: "j", jobHandler: async () => undefined });
    await waitFor(() => calls >= 1);
    w.stop();
    await new Promise((r) => setTimeout(r, 30));
    await w.start();
    await waitFor(() => calls >= 2 && w.activeTransport === "falcon");
  });
});
