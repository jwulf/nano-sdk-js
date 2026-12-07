// CAMUNDA_AUTH_STRATEGY=BEARER: static `Authorization: Bearer <token>` on REST,
// the /v2/topology probe and the Falcon WebSocket upgrade, against a local
// token-protected mock gateway (mirrors Nano >= 0.16.0 remote auth).
import { createServer, type IncomingMessage, type Server } from "node:http";
import type { AddressInfo } from "node:net";

import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { WebSocketServer } from "ws";

import { BearerConfigError, NanoAuthError, resolveBearer } from "../src/auth.js";
import { _clearDetectionCache } from "../src/detect.js";
import { createCamundaClient } from "../src/index.js";

const TOKEN = "s3cret-token";

interface Seen {
  path: string;
  auth: string | undefined;
  upgrade: boolean;
}

function startGateway(requiredToken: string): Promise<{
  restAddress: string;
  seen: Seen[];
  setToken: (t: string) => void;
  dropClients: () => void;
  close: () => Promise<void>;
}> {
  return new Promise((resolve) => {
    const seen: Seen[] = [];
    let current = requiredToken;
    const ok = (req: IncomingMessage) => req.headers.authorization === `Bearer ${current}`;
    const http: Server = createServer((req, res) => {
      seen.push({ path: req.url ?? "", auth: req.headers.authorization, upgrade: false });
      if (!ok(req)) {
        res.writeHead(401, { "content-type": "application/json" }).end("{}");
        return;
      }
      res.writeHead(200, { "content-type": "application/json" });
      res.end(
        JSON.stringify({
          brokers: [],
          clusterSize: 1,
          partitionsCount: 1,
          replicationFactor: 1,
          gatewayVersion: "8.8.0",
          lastCompletedChangeId: "-1",
          nano: { engine: "nanobpmn", version: "0.16.0", falconPath: "/falcon" },
        }),
      );
    });
    const wss = new WebSocketServer({
      server: http,
      verifyClient: (info: { req: IncomingMessage }) => {
        seen.push({ path: info.req.url ?? "", auth: info.req.headers.authorization, upgrade: true });
        return ok(info.req);
      },
    });
    wss.on("connection", (ws) => {
      ws.send(JSON.stringify({ type: "welcome", submissionCredits: 8, heartbeatMs: 0 }));
      ws.on("message", (data) => {
        const f = JSON.parse(data.toString());
        if (f.type === "createInstance") {
          ws.send(JSON.stringify({ type: "commandResult", corr: f.corr, status: 200, body: { processInstanceKey: "42" } }));
        }
      });
    });
    http.listen(0, "127.0.0.1", () => {
      const { port } = http.address() as AddressInfo;
      resolve({
        restAddress: `http://127.0.0.1:${port}`,
        seen,
        setToken: (t: string) => { current = t; },
        dropClients: () => { for (const c of wss.clients) c.terminate(); },
        close: () =>
          new Promise<void>((done) => {
            for (const c of wss.clients) c.terminate();
            wss.close(() => http.close(() => done()));
          }),
      });
    });
  });
}

const ENV_KEYS = [
  "CAMUNDA_AUTH_STRATEGY",
  "CAMUNDA_BEARER_TOKEN",
  "CAMUNDA_CLIENT_ID",
  "CAMUNDA_CLIENT_SECRET",
  "CAMUNDA_BASIC_AUTH_USERNAME",
  "CAMUNDA_BASIC_AUTH_PASSWORD",
];
beforeEach(() => {
  _clearDetectionCache();
  for (const k of ENV_KEYS) delete process.env[k];
});
afterEach(() => {
  for (const k of ENV_KEYS) delete process.env[k];
});

describe("resolveBearer config parsing", () => {
  it("explicit BEARER with token", () => {
    const r = resolveBearer({ config: { CAMUNDA_AUTH_STRATEGY: "BEARER", CAMUNDA_BEARER_TOKEN: TOKEN } });
    expect(r.token).toBe(TOKEN);
    expect(r.upstreamOpts.config.CAMUNDA_AUTH_STRATEGY).toBe("NONE");
    expect(r.upstreamOpts.config.CAMUNDA_BEARER_TOKEN).toBeUndefined();
    expect(typeof r.upstreamOpts.fetch).toBe("function");
  });

  it("explicit BEARER from env", () => {
    process.env.CAMUNDA_AUTH_STRATEGY = "BEARER";
    process.env.CAMUNDA_BEARER_TOKEN = TOKEN;
    expect(resolveBearer({}).token).toBe(TOKEN);
  });

  it("implicit: only a token set selects BEARER", () => {
    expect(resolveBearer({ config: { CAMUNDA_BEARER_TOKEN: TOKEN } }).token).toBe(TOKEN);
    expect(resolveBearer({ env: { CAMUNDA_BEARER_TOKEN: TOKEN } }).token).toBe(TOKEN);
  });

  it("implicit detection does not override OAuth or Basic credentials", () => {
    expect(
      resolveBearer({ config: { CAMUNDA_BEARER_TOKEN: TOKEN, CAMUNDA_CLIENT_ID: "a", CAMUNDA_CLIENT_SECRET: "b" } }).token,
    ).toBeNull();
    expect(
      resolveBearer({ config: { CAMUNDA_BEARER_TOKEN: TOKEN, CAMUNDA_BASIC_AUTH_USERNAME: "u" } }).token,
    ).toBeNull();
  });

  it("an explicit other strategy wins over a token", () => {
    const r = resolveBearer({ config: { CAMUNDA_AUTH_STRATEGY: "NONE", CAMUNDA_BEARER_TOKEN: TOKEN } });
    expect(r.token).toBeNull();
    expect(r.upstreamOpts.config.CAMUNDA_BEARER_TOKEN).toBeUndefined();
  });

  it("BEARER without a token is a construction-time config error", () => {
    expect(() => resolveBearer({ config: { CAMUNDA_AUTH_STRATEGY: "BEARER" } })).toThrow(BearerConfigError);
    expect(() =>
      createCamundaClient({ config: { CAMUNDA_AUTH_STRATEGY: "BEARER", CAMUNDA_REST_ADDRESS: "http://x" } }),
    ).toThrow(/CAMUNDA_BEARER_TOKEN/);
  });

  it("does not leak the token into the upstream config dump", () => {
    const c = createCamundaClient({
      config: { CAMUNDA_AUTH_STRATEGY: "BEARER", CAMUNDA_BEARER_TOKEN: TOKEN, CAMUNDA_REST_ADDRESS: "http://x", CAMUNDA_TRANSPORT: "rest" },
    });
    expect(JSON.stringify(c.getConfig())).not.toContain(TOKEN);
  });
});

describe("BEARER on the wire", () => {
  let gw: Awaited<ReturnType<typeof startGateway>>;
  let client: ReturnType<typeof createCamundaClient> | undefined;
  afterEach(async () => {
    client?.stopAllWorkers();
    client = undefined;
    await gw?.close();
  });

  it("sends the header on a REST call, the probe and the Falcon upgrade", async () => {
    gw = await startGateway(TOKEN);
    client = createCamundaClient({
      config: { CAMUNDA_AUTH_STRATEGY: "BEARER", CAMUNDA_BEARER_TOKEN: TOKEN, CAMUNDA_REST_ADDRESS: gw.restAddress },
    });
    // Plain REST operation via the upstream client.
    await client.getTopology();
    const rest = gw.seen.filter((s) => !s.upgrade);
    expect(rest.length).toBeGreaterThan(0);
    expect(rest.every((s) => s.auth === `Bearer ${TOKEN}`)).toBe(true);

    gw.seen.length = 0;
    // createProcessInstance → detection probe + Falcon upgrade.
    const r: any = await client.createProcessInstance({ processDefinitionId: "p" } as any);
    expect(r.processInstanceKey).toBe("42");
    const probe = gw.seen.find((s) => !s.upgrade && s.path.endsWith("/v2/topology"));
    expect(probe?.auth).toBe(`Bearer ${TOKEN}`);
    const upgrade = gw.seen.find((s) => s.upgrade);
    expect(upgrade?.path).toBe("/falcon");
    expect(upgrade?.auth).toBe(`Bearer ${TOKEN}`);
  });

  it("a 401 on the probe is an auth error, not a silent REST fallback", async () => {
    gw = await startGateway(TOKEN);
    const warn = vi.spyOn(console, "warn").mockImplementation(() => {});
    client = createCamundaClient({
      config: { CAMUNDA_AUTH_STRATEGY: "BEARER", CAMUNDA_BEARER_TOKEN: "wrong", CAMUNDA_REST_ADDRESS: gw.restAddress },
    });
    await expect(client.createProcessInstance({ processDefinitionId: "p" } as any)).rejects.toBeInstanceOf(NanoAuthError);
    expect(warn.mock.calls.some((c) => String(c[0]).includes("Falcon transport unavailable"))).toBe(false);
    warn.mockRestore();
  });

  it("a 401 on the Falcon upgrade is an auth error", async () => {
    gw = await startGateway(TOKEN);
    const { FalconTransport } = await import("../src/transport.js");
    const t = new FalconTransport(gw.restAddress, "/falcon", undefined, 2000, { authorization: "Bearer wrong" });
    await expect(t.connect()).rejects.toBeInstanceOf(NanoAuthError);
    t.close();
  });

  it("a 401 on an unauthenticated probe (OAUTH/BASIC/NONE) stays on REST, not an auth error", async () => {
    gw = await startGateway(TOKEN);
    const { detectNano } = await import("../src/detect.js");
    await expect(detectNano(gw.restAddress, fetch, {})).resolves.toBeNull();
  });

  it("an unauthenticated probe's cached null does not block a later BEARER client", async () => {
    gw = await startGateway(TOKEN);
    const { detectNano } = await import("../src/detect.js");
    await expect(detectNano(gw.restAddress, fetch, {})).resolves.toBeNull();
    await expect(
      detectNano(gw.restAddress, fetch, { Authorization: `Bearer ${TOKEN}` }),
    ).resolves.toMatchObject({ falconPath: "/falcon" });
  });

  it("a 401 on an unauthenticated Falcon upgrade is a plain connect failure, not an auth error", async () => {
    gw = await startGateway(TOKEN);
    const { FalconTransport } = await import("../src/transport.js");
    const t = new FalconTransport(gw.restAddress, "/falcon", undefined, 2000, { "x-trace": "1" });
    const err = await t.connect().catch((e) => e);
    expect(err).toBeInstanceOf(Error);
    expect(err).not.toBeInstanceOf(NanoAuthError);
    t.close();
  });

  it("a rejected token on background reconnect is terminal and observable", async () => {
    gw = await startGateway(TOKEN);
    const { FalconTransport } = await import("../src/transport.js");
    const t = new FalconTransport(gw.restAddress, "/falcon", undefined, 2000, { authorization: `Bearer ${TOKEN}` });
    await t.connect();
    gw.setToken("rotated");
    gw.dropClients();
    await new Promise((r) => setTimeout(r, 50));
    await expect(t.connect()).rejects.toBeInstanceOf(NanoAuthError);
    await expect(t.connect()).rejects.toBeInstanceOf(NanoAuthError);
    t.close();
  });

  it("a worker whose initialization hits an auth error rejects start()", async () => {
    gw = await startGateway(TOKEN);
    const err = vi.spyOn(console, "error").mockImplementation(() => {});
    client = createCamundaClient({
      config: { CAMUNDA_AUTH_STRATEGY: "BEARER", CAMUNDA_BEARER_TOKEN: "wrong", CAMUNDA_REST_ADDRESS: gw.restAddress },
    });
    const w: any = client.createJobWorker({ jobType: "j", jobHandler: async () => undefined } as any);
    await vi.waitFor(() => expect(err).toHaveBeenCalled());
    await expect(w.start()).rejects.toBeInstanceOf(NanoAuthError);
    err.mockRestore();
  });
  it("a worker restart after a terminal reconnect auth failure rejects start()", async () => {
    gw = await startGateway(TOKEN);
    const { FalconTransport } = await import("../src/transport.js");
    const { NanoJobWorker } = await import("../src/nanoWorker.js");
    const t = new FalconTransport(gw.restAddress, "/falcon", undefined, 2000, { authorization: `Bearer ${TOKEN}` });
    const w = new NanoJobWorker(t, { jobType: "j", jobHandler: async () => undefined as any, autoStart: false });
    await w.start();
    gw.setToken("rotated");
    gw.dropClients();
    await vi.waitFor(() => expect(t.terminalAuthError).toBeInstanceOf(NanoAuthError));
    // Without stop(): the stale resolved subscription must not mask the failure.
    await expect(w.start()).rejects.toBeInstanceOf(NanoAuthError);
    // stop() + start(): also rejects.
    w.stop();
    await expect(w.start()).rejects.toBeInstanceOf(NanoAuthError);
    t.close();
  });

  it("a wrapped (restart-hooked) worker restart after a terminal auth failure rejects start()", async () => {
    gw = await startGateway(TOKEN);
    const { FalconTransport } = await import("../src/transport.js");
    const { NanoJobWorker } = await import("../src/nanoWorker.js");
    const t = new FalconTransport(gw.restAddress, "/falcon", undefined, 2000, { authorization: `Bearer ${TOKEN}` });
    const w = new NanoJobWorker(t, { jobType: "j", jobHandler: async () => undefined as any, autoStart: false });
    const hook = vi.fn();
    await w.start();
    w.setRestartHook(hook);
    gw.setToken("rotated");
    gw.dropClients();
    await vi.waitFor(() => expect(t.terminalAuthError).toBeInstanceOf(NanoAuthError));
    await expect(w.start()).rejects.toBeInstanceOf(NanoAuthError);
    w.stop();
    await expect(w.start()).rejects.toBeInstanceOf(NanoAuthError);
    expect(hook).not.toHaveBeenCalled();
    t.close();
  });

  it("a worker on a transport already auth-failed rejects start() instead of falling back to REST", async () => {
    gw = await startGateway(TOKEN);
    const err = vi.spyOn(console, "error").mockImplementation(() => {});
    const warn = vi.spyOn(console, "warn").mockImplementation(() => {});
    client = createCamundaClient({
      config: { CAMUNDA_AUTH_STRATEGY: "BEARER", CAMUNDA_BEARER_TOKEN: TOKEN, CAMUNDA_REST_ADDRESS: gw.restAddress },
    });
    await client.createProcessInstance({ processDefinitionId: "p" } as any);
    gw.setToken("rotated");
    gw.dropClients();
    await new Promise((r) => setTimeout(r, 300));
    const w: any = client.createJobWorker({ jobType: "j", jobHandler: async () => undefined } as any);
    await vi.waitFor(() => expect(err).toHaveBeenCalled());
    await expect(w.start()).rejects.toBeInstanceOf(NanoAuthError);
    expect(warn.mock.calls.some((c) => String(c[0]).includes("falling back to REST job worker"))).toBe(false);
    err.mockRestore();
    warn.mockRestore();
  });
});
