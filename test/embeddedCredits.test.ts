// Embedded transport must honour the worker's live free slots on (re)subscribe,
// so a stop()/start() with jobs still held never exceeds maxParallelJobs.
import { describe, expect, it } from "vitest";

import { EmbeddedTransport, type EmbeddedHost, type EmbeddedJob } from "../src/embedded.js";
import { NanoJobWorker } from "../src/nanoWorker.js";

describe("embedded transport credits", () => {
  it("keeps outstanding jobs' slots across a worker restart", async () => {
    let next = 1;
    const asked: number[] = [];
    const host: EmbeddedHost = {
      deploy: async () => ({ processIds: [] }),
      createInstance: async () => ({ processInstanceKey: "1" }),
      activateJobs: async (type, max) => {
        asked.push(max);
        const out: EmbeddedJob[] = [];
        for (let i = 0; i < max; i++)
          out.push({ jobKey: String(next++), type, processInstanceKey: "1", elementId: "e", retries: 3, variables: {} });
        return out;
      },
      completeJob: () => new Promise<void>(() => {}), // host never acknowledges
      failJob: async () => {},
      instanceCompleted: () => true,
      instanceVariables: () => ({}),
      tick: () => {},
    };
    const t = new EmbeddedTransport(host, 5);
    let received = 0;
    const w = new NanoJobWorker(t as any, {
      jobType: "t",
      maxParallelJobs: 1,
      jobHandler: (job: any) => {
        received += 1;
        return job.complete({});
      },
    });
    await new Promise((r) => setTimeout(r, 50));
    expect(received).toBe(1);
    w.stop();
    await w.start();
    await new Promise((r) => setTimeout(r, 50));
    expect(received).toBe(1);
    w.stop();
    t.close();
  });
});
