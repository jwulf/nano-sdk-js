// A slot freed while a restart's subscribe is still awaiting connect() must be
// counted once: by the subscribe's live free-slot read, not also as a grant.
import { describe, expect, it } from "vitest";
import { NanoJobWorker } from "../src/nanoWorker.js";

describe("restart credit race", () => {
  it("does not grant a credit for a slot freed before resubscribe reads free slots", async () => {
    const grants: number[] = [];
    const subscribed: number[] = [];
    let held: any = null;
    let releaseConnect: () => void = () => {};
    let first = true;
    const t: any = {
      subscribe: async (sub: any) => {
        if (first) {
          first = false;
          subscribed.push(sub.availableCredits());
          sub.onJob({ jobKey: "1", type: "t", retries: 3, variables: {} });
          return;
        }
        await new Promise<void>((r) => (releaseConnect = r)); // connect pending
        subscribed.push(sub.availableCredits());
      },
      unsubscribe: () => {},
      grantCredits: (_t: string, n: number) => grants.push(n),
    };
    const w = new NanoJobWorker(t, {
      jobType: "t",
      maxParallelJobs: 1,
      jobHandler: (job: any) => {
        held = job;
        return new Promise(() => {});
      },
    });
    await new Promise((r) => setTimeout(r, 10));
    expect(subscribed).toEqual([1]);
    w.stop();
    const started = w.start();
    await held.ignore(); // frees the slot while connect is pending
    releaseConnect();
    await started;
    expect(subscribed).toEqual([1, 1]);
    expect(grants).toEqual([]); // counted once, by the subscribe read
    w.stop();
  });
});
