// Issue #16: Falcon job commands (complete/fail/throwError) must settle on Nano's
// correlated `commandResult` ack — not on send. Integration tests against an
// in-process fake Falcon gateway that honours job credits and holds acks.
import { createServer, type Server } from "node:http";
import type { AddressInfo } from "node:net";

import { afterEach, describe, expect, it } from "vitest";
import { WebSocketServer, type WebSocket } from "ws";

import { NanoJobWorker } from "../src/nanoWorker.js";
import {
  FalconTransport,
  JobCommandError,
  JobCommandOutcomeUnknownError,
  isRetryableCommandStatus,
} from "../src/transport.js";

type Frame = Record<string, any>;

interface FakeGateway {
  restAddress: string;
  /** Job commands received and not yet acked. */
  commands: Frame[];
  /** Every subscribe frame received (one per (re)connect). */
  subscribes: Frame[];
  /** Max (jobs pushed - credits... ) i.e. outstanding jobs held by the client. */
  outstanding: () => number;
  maxOutstanding: () => number;
  /** Ack a held command (removes it from `commands`). */
  ack: (c: Frame, status?: number, body?: unknown) => void;
  /** Drop every client socket (link loss). */
  dropLinks: () => void;
  close: () => Promise<void>;
}

/** A gateway with `totalJobs` jobs of type "t" that pushes while the client has credits. */
function startGateway(totalJobs: number): Promise<FakeGateway> {
  return new Promise((resolve) => {
    const http: Server = createServer();
    const wss = new WebSocketServer({ server: http });
    const sockets: WebSocket[] = [];
    const commands: Frame[] = [];
    const subscribes: Frame[] = [];
    let nextJob = 1;
    let credits = 0;
    let outstanding = 0;
    let maxOutstanding = 0;
    let current: WebSocket | null = null;
    const pump = () => {
      while (current && credits > 0 && nextJob <= totalJobs) {
        credits -= 1;
        outstanding += 1;
        maxOutstanding = Math.max(maxOutstanding, outstanding);
        current.send(
          JSON.stringify({ type: "job", job: { type: "t", jobKey: String(nextJob++), processInstanceKey: "1", retries: 3 } }),
        );
      }
    };
    wss.on("connection", (ws) => {
      sockets.push(ws);
      current = ws;
      ws.send(JSON.stringify({ type: "welcome", submissionCredits: 8, heartbeatMs: 0 }));
      ws.on("message", (data) => {
        const f = JSON.parse(data.toString()) as Frame;
        if (f.type === "subscribe") {
          subscribes.push(f);
          credits = f.jobCredits;
          pump();
        } else if (f.type === "jobCredits") {
          credits += f.n;
          pump();
        } else if (["completeJob", "failJob", "throwError"].includes(f.type)) {
          commands.push({ ...f, ws });
        }
      });
    });
    http.listen(0, "127.0.0.1", () => {
      const { port } = http.address() as AddressInfo;
      resolve({
        restAddress: `http://127.0.0.1:${port}`,
        commands,
        subscribes,
        outstanding: () => outstanding,
        maxOutstanding: () => maxOutstanding,
        ack: (c, status = 204, body = null) => {
          commands.splice(commands.indexOf(c), 1);
          if (status >= 200 && status < 300) outstanding -= 1;
          (c.ws as WebSocket).send(JSON.stringify({ type: "commandResult", corr: c.corr, status, body }));
        },
        dropLinks: () => {
          current = null;
          for (const s of sockets) s.terminate();
        },
        close: () =>
          new Promise<void>((done) => {
            for (const s of sockets) s.terminate();
            wss.close(() => http.close(() => done()));
          }),
      });
    });
  });
}

const sleep = (ms: number) => new Promise<void>((r) => setTimeout(r, ms));
async function waitFor(p: () => boolean, timeoutMs = 3000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (!p()) {
    if (Date.now() > deadline) throw new Error("waitFor timed out");
    await sleep(10);
  }
}

describe("Falcon job commands settle on commandResult ack (issue #16)", () => {
  let gw: FakeGateway | undefined;
  let t: FalconTransport | undefined;
  let w: NanoJobWorker | undefined;

  afterEach(async () => {
    w?.stop();
    t?.close();
    if (gw) await gw.close();
    gw = t = w = undefined;
  });

  it("bounds in-flight jobs + unacked commands by maxParallelJobs while acks are delayed", async () => {
    gw = await startGateway(20);
    t = new FalconTransport(gw.restAddress, "/falcon");
    const results: Promise<unknown>[] = [];
    w = new NanoJobWorker(t, {
      jobType: "t",
      maxParallelJobs: 3,
      jobHandler: (job: any) => {
        const p = job.complete({});
        results.push(p);
        return p;
      },
    });
    await waitFor(() => gw!.commands.length === 3);
    // Acks are withheld: no further job may be pushed.
    await sleep(100);
    expect(gw.commands.length).toBe(3);
    expect(gw.maxOutstanding()).toBe(3);
    // Unique non-zero corrs.
    const corrs = gw.commands.map((c) => c.corr);
    expect(new Set(corrs).size).toBe(3);
    expect(corrs.every((c) => typeof c === "number" && c > 0)).toBe(true);
    // Drain all 20 one ack at a time; never more than 3 outstanding.
    let acked = 0;
    while (acked < 20) {
      await waitFor(() => gw!.commands.length > 0);
      gw.ack(gw.commands[0]!);
      acked += 1;
    }
    await Promise.all(results);
    expect(gw.maxOutstanding()).toBe(3);
  });

  it("resolves complete() only after the ack arrives", async () => {
    gw = await startGateway(1);
    t = new FalconTransport(gw.restAddress, "/falcon");
    let settled = false;
    let done!: Promise<unknown>;
    w = new NanoJobWorker(t, {
      jobType: "t",
      maxParallelJobs: 1,
      jobHandler: (job: any) => {
        done = job.complete({ a: 1 }).then((r: unknown) => {
          settled = true;
          return r;
        });
        return done;
      },
    });
    await waitFor(() => gw!.commands.length === 1);
    await sleep(50);
    expect(settled).toBe(false);
    gw.ack(gw.commands[0]!);
    await done;
    expect(settled).toBe(true);
  });

  it("attributes a rejected ack to its job and applies the retry rule", async () => {
    gw = await startGateway(1);
    t = new FalconTransport(gw.restAddress, "/falcon", undefined, undefined, undefined, undefined, {
      maxAttempts: 3,
      baseDelayMs: 1,
      maxDelayMs: 2,
    });
    let outcome: unknown;
    w = new NanoJobWorker(t, {
      jobType: "t",
      maxParallelJobs: 1,
      jobHandler: (job: any) => job.complete({}).catch((e: unknown) => ((outcome = e), job)),
    });
    // Backpressure 503 is retried with the same jobKey and a fresh corr.
    await waitFor(() => gw!.commands.length === 1);
    const first = gw.commands[0]!;
    gw.ack(first, 503, { title: "RESOURCE_EXHAUSTED" });
    await waitFor(() => gw!.commands.length === 1);
    const second = gw.commands[0]!;
    expect(second.jobKey).toBe(first.jobKey);
    expect(second.corr).not.toBe(first.corr);
    // A 404 is final: surfaced for that job, not retried.
    gw.ack(second, 404, { title: "NOT_FOUND" });
    await waitFor(() => outcome !== undefined);
    expect(outcome).toBeInstanceOf(JobCommandError);
    expect((outcome as JobCommandError).jobKey).toBe("1");
    expect((outcome as JobCommandError).status).toBe(404);
    await sleep(30);
    expect(gw.commands.length).toBe(0);
  });

  it("retries send the variables as they were at call time, even if the caller mutates them", async () => {
    gw = await startGateway(1);
    t = new FalconTransport(gw.restAddress, "/falcon", undefined, undefined, undefined, undefined, {
      maxAttempts: 3,
      baseDelayMs: 1,
      maxDelayMs: 2,
    });
    const vars: Record<string, unknown> = { n: 1 };
    w = new NanoJobWorker(t, {
      jobType: "t",
      maxParallelJobs: 1,
      jobHandler: (job: any) => {
        const p = job.complete(vars);
        vars.n = 2;
        return p;
      },
    });
    await waitFor(() => gw!.commands.length === 1);
    expect(gw.commands[0]!.variables).toEqual({ n: 1 });
    gw.ack(gw.commands[0]!, 503, { title: "RESOURCE_EXHAUSTED" });
    await waitFor(() => gw!.commands.length === 1);
    expect(gw.commands[0]!.variables).toEqual({ n: 1 });
    gw.ack(gw.commands[0]!);
  });

  it("reports an unknown outcome, not success, when the link drops with acks pending", async () => {
    gw = await startGateway(2);
    t = new FalconTransport(gw.restAddress, "/falcon");
    const outcomes: unknown[] = [];
    w = new NanoJobWorker(t, {
      jobType: "t",
      maxParallelJobs: 2,
      jobHandler: (job: any) =>
        job.complete({}).then(
          () => outcomes.push("ok"),
          (e: unknown) => outcomes.push(e),
        ),
    });
    await waitFor(() => gw!.commands.length === 2);
    gw.dropLinks();
    await waitFor(() => outcomes.length === 2);
    for (const o of outcomes) {
      expect(o).toBeInstanceOf(JobCommandOutcomeUnknownError);
      expect((o as JobCommandOutcomeUnknownError).reason).toBe("link-lost");
    }
  });

  it("resubscribes after reconnect with only the free slots, then replenishes up to the limit", async () => {
    gw = await startGateway(10);
    t = new FalconTransport(gw.restAddress, "/falcon");
    const gates: Array<() => void> = [];
    let received = 0;
    w = new NanoJobWorker(t, {
      jobType: "t",
      maxParallelJobs: 3,
      jobHandler: async (job: any) => {
        received += 1;
        await new Promise<void>((r) => gates.push(r));
        return job.complete({});
      },
    });
    // Two handlers stay running across the reconnect; one slot is free.
    await waitFor(() => gates.length === 3);
    gates.shift()!();
    await waitFor(() => gw!.commands.length === 1);
    gw.ack(gw.commands[0]!);
    await waitFor(() => gates.length === 3); // freed slot refilled
    gates.shift()!();
    await waitFor(() => gw!.commands.length === 1);
    gw.dropLinks(); // the pending command settles (outcome unknown) and frees its slot
    await waitFor(() => gw!.subscribes.length === 2);
    // 3 slots minus the 2 handlers still running.
    expect(gw.subscribes[1]!.jobCredits).toBe(1);
    await waitFor(() => gates.length === 3);
    await sleep(50);
    expect(gates.length).toBe(3);
    // Settling the retained jobs replenishes credits without exceeding the limit.
    while (received < 10 || gates.length > 0 || gw.commands.length > 0) {
      await waitFor(() => gates.length > 0 || gw!.commands.length > 0);
      if (gates.length > 0) gates.shift()!();
      await waitFor(() => gw!.commands.length > 0);
      gw.ack(gw.commands[0]!);
      await sleep(10);
      expect(gates.length + gw.commands.length).toBeLessThanOrEqual(3);
    }
    expect(received).toBe(10);
  });

  it("reports an unknown outcome when the ack times out", async () => {
    gw = await startGateway(1);
    t = new FalconTransport(gw.restAddress, "/falcon", undefined, undefined, undefined, 50);
    let outcome: unknown;
    w = new NanoJobWorker(t, {
      jobType: "t",
      maxParallelJobs: 1,
      jobHandler: (job: any) => job.complete({}).catch((e: unknown) => ((outcome = e), job)),
    });
    await waitFor(() => outcome !== undefined);
    expect(outcome).toBeInstanceOf(JobCommandOutcomeUnknownError);
    expect((outcome as JobCommandOutcomeUnknownError).reason).toBe("timeout");
  });

  it("does not replenish credits for commands settling after stop()", async () => {
    gw = await startGateway(5);
    t = new FalconTransport(gw.restAddress, "/falcon");
    w = new NanoJobWorker(t, { jobType: "t", maxParallelJobs: 1, jobHandler: (job: any) => job.complete({}) });
    await waitFor(() => gw!.commands.length === 1);
    w.stop();
    gw.ack(gw.commands[0]!);
    await sleep(100);
    // No credit was granted after stop, so no new job was pushed.
    expect(gw.commands.length).toBe(0);
    expect(gw.outstanding()).toBe(0);
  });

  it("never raises an unhandled rejection when the handler fires an action without awaiting", async () => {
    const unhandled: unknown[] = [];
    const onUnhandled = (e: unknown) => unhandled.push(e);
    process.on("unhandledRejection", onUnhandled);
    try {
      gw = await startGateway(1);
      t = new FalconTransport(gw.restAddress, "/falcon", undefined, undefined, undefined, 30);
      w = new NanoJobWorker(t, {
        jobType: "t",
        maxParallelJobs: 1,
        jobHandler: (job: any) => {
          void job.complete({});
          void job.complete({}); // duplicate action, also not awaited
        },
      });
      await waitFor(() => gw!.commands.length === 1);
      await sleep(150); // ack times out -> rejection
      expect(unhandled).toEqual([]);
    } finally {
      process.off("unhandledRejection", onUnhandled);
    }
  });

  it("leaves no pending entry when serialization fails", async () => {
    gw = await startGateway(0);
    t = new FalconTransport(gw.restAddress, "/falcon");
    await t.connect();
    const circular: Record<string, unknown> = {};
    circular.self = circular;
    await expect(t.completeJob("9", circular)).rejects.toBeInstanceOf(TypeError);
    expect((t as any).pending.size).toBe(0);
    expect(gw.commands.length).toBe(0);
  });

  it("reports an unknown outcome and cleans up when the socket send throws", async () => {
    gw = await startGateway(0);
    t = new FalconTransport(gw.restAddress, "/falcon");
    await t.connect();
    (t as any).ws.send = () => {
      throw new Error("boom");
    };
    const e = await t.completeJob("9", {}).catch((x: unknown) => x);
    expect(e).toBeInstanceOf(JobCommandOutcomeUnknownError);
    expect((e as JobCommandOutcomeUnknownError).reason).toBe("link-lost");
    expect((t as any).pending.size).toBe(0);
  });

  it("keeps the unknown-outcome error when returning the slot's credit also throws", async () => {
    gw = await startGateway(1);
    t = new FalconTransport(gw.restAddress, "/falcon");
    let outcome: unknown;
    w = new NanoJobWorker(t, {
      jobType: "t",
      maxParallelJobs: 1,
      jobHandler: (job: any) => {
        (t as any).ws.send = () => {
          throw new Error("socket dead");
        };
        return job.complete({}).catch((e: unknown) => ((outcome = e), job));
      },
    });
    await waitFor(() => outcome !== undefined);
    expect(outcome).toBeInstanceOf(JobCommandOutcomeUnknownError);
  });

  it("fails a job whose handler throws before acting: decremented retries, one command, credit only after ack", async () => {
    gw = await startGateway(2);
    t = new FalconTransport(gw.restAddress, "/falcon");
    w = new NanoJobWorker(t, {
      jobType: "t",
      maxParallelJobs: 1,
      jobHandler: () => {
        throw new Error("kaboom");
      },
    });
    await waitFor(() => gw!.commands.length === 1);
    const c = gw.commands[0]!;
    expect(c.type).toBe("failJob");
    expect(c.jobKey).toBe("1");
    expect(c.retries).toBe(2);
    await sleep(100);
    // Exactly one command; no credit replenished while the ack is pending.
    expect(gw.commands.length).toBe(1);
    expect(gw.outstanding()).toBe(1);
    gw.ack(c);
    await waitFor(() => gw!.commands.length === 1 && gw!.commands[0]!.jobKey === "2");
    gw.ack(gw.commands[0]!);
  });

  it("sends no second command when the handler throws after starting complete()", async () => {
    gw = await startGateway(2);
    t = new FalconTransport(gw.restAddress, "/falcon");
    const errSpy = console.error;
    console.error = () => undefined;
    try {
      w = new NanoJobWorker(t, {
        jobType: "t",
        maxParallelJobs: 1,
        jobHandler: (job: any) => {
          void job.complete({});
          throw new Error("after complete");
        },
      });
      await waitFor(() => gw!.commands.length === 1);
      await sleep(100);
      expect(gw.commands.length).toBe(1);
      expect(gw.commands[0]!.type).toBe("completeJob");
      expect(gw.outstanding()).toBe(1);
      gw.ack(gw.commands[0]!);
      await waitFor(() => gw!.commands.length === 1 && gw!.commands[0]!.jobKey === "2");
      expect(gw.commands[0]!.type).toBe("completeJob");
      gw.ack(gw.commands[0]!);
    } finally {
      console.error = errSpy;
    }
  });

  it("classifies statuses like the REST retry rule", () => {
    expect(isRetryableCommandStatus(429, null)).toBe(true);
    expect(isRetryableCommandStatus(503, { title: "RESOURCE_EXHAUSTED" })).toBe(true);
    expect(isRetryableCommandStatus(503, { title: "OTHER" })).toBe(false);
    expect(isRetryableCommandStatus(500, { detail: "x RESOURCE_EXHAUSTED y" })).toBe(true);
    expect(isRetryableCommandStatus(500, {})).toBe(false);
    expect(isRetryableCommandStatus(404, {})).toBe(false);
    expect(isRetryableCommandStatus(409, {})).toBe(false);
  });
});
