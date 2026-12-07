// Directly constructed NanoJobWorkers must publish "falcon" once subscribed.
import { describe, expect, it } from "vitest";

import { NanoJobWorker } from "../src/nanoWorker.js";

function fakeTransport(gate?: Promise<void>) {
  return {
    terminalAuthError: null,
    subscribe: async () => { if (gate) await gate; },
    unsubscribe: () => {},
  } as any;
}
const handler = async () => undefined as any;

describe("direct NanoJobWorker active transport", () => {
  it("publishes falcon after a successful start()", async () => {
    const seen: string[] = [];
    const w = new NanoJobWorker(fakeTransport(), { jobType: "j", jobHandler: handler, autoStart: false, onTransportChange: (t) => seen.push(t) });
    await w.start();
    expect(w.activeTransport).toBe("falcon");
    expect(seen).toEqual(["falcon"]);
    w.stop();
  });

  it("publishes falcon after deferred bindTransport()", async () => {
    const w = new NanoJobWorker(null, { jobType: "j", jobHandler: handler, autoStart: false });
    await w.start();
    expect(w.activeTransport).toBe("pending");
    w.bindTransport(fakeTransport());
    await new Promise((r) => setTimeout(r, 0));
    expect(w.activeTransport).toBe("falcon");
    w.stop();
  });

  it("does not publish falcon for an attempt cancelled by stop()", async () => {
    let open!: () => void;
    const w = new NanoJobWorker(fakeTransport(new Promise<void>((r) => (open = r))), { jobType: "j", jobHandler: handler, autoStart: false });
    const p = w.start();
    w.stop();
    open();
    await p;
    expect(w.activeTransport).toBe("pending");
  });

  it("leaves promotion to the wrapper when a restart hook is set", async () => {
    const w = new NanoJobWorker(fakeTransport(), { jobType: "j", jobHandler: handler, autoStart: false });
    w.setRestartHook(() => {});
    await w.startInternal();
    expect(w.activeTransport).toBe("pending");
    w.stop();
  });
});
