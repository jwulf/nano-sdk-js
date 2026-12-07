// Compile-time check (run by `npm run typecheck`): the public factory's types
// expose the worker transport API without casts.
// https://github.com/jwulf/nano-sdk-js/pull/21
import { describe, expect, it } from "vitest";
import { createCamundaClient, type ActiveTransport } from "../src/index.js";

describe("worker transport typing", () => {
  it("accepts onTransportChange and exposes activeTransport", () => {
    const client = createCamundaClient({
      config: { CAMUNDA_AUTH_STRATEGY: "NONE", CAMUNDA_REST_ADDRESS: "http://127.0.0.1:9", CAMUNDA_TRANSPORT: "rest" },
    });
    const seen: ActiveTransport[] = [];
    const w = client.createJobWorker({
      jobType: "typing",
      jobTimeoutMs: 1000,
      maxParallelJobs: 1,
      jobHandler: async (job) => job.ignore(),
      onTransportChange: (t) => seen.push(t),
    });
    const t: ActiveTransport = w.activeTransport;
    expect(t).toBe("rest");
    w.stop();
    client.stopAllWorkers();
  });
});
