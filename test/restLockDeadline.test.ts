// A REST-activated job waiting for a shared slot must never start its handler
// after (or too close to) its lock deadline: the broker would re-activate it
// elsewhere and the job would be processed twice.
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { NanoJobWorker } from "../src/nanoWorker.js";

const mk = () => new NanoJobWorker(null, { jobType: "j", maxParallelJobs: 1, jobHandler: async () => undefined as any, autoStart: false });

describe("REST job lock deadline", () => {
  beforeEach(() => { vi.useFakeTimers(); vi.spyOn(console, "warn").mockImplementation(() => undefined); });
  afterEach(() => { vi.useRealTimers(); vi.restoreAllMocks(); });

  it("a slot granted after the lock expiry never invokes the handler", async () => {
    const w = mk();
    let finish!: () => void;
    const busy = w.trackExternalJob(() => new Promise<void>((r) => { finish = r; }));
    let ran = false;
    const onExpired = vi.fn();
    const late = w.trackExternalJob(() => { ran = true; }, { lockDeadline: Date.now() + 5000, onExpired });
    await vi.advanceTimersByTimeAsync(6000);
    finish(); // slot frees only after the lock has expired
    await busy;
    await expect(late).resolves.toBeUndefined();
    expect(ran).toBe(false);
    expect(onExpired).toHaveBeenCalledTimes(1);
    expect(w.expiredBeforeStart).toBe(1);
    // The slot was not leaked: a fresh job runs immediately.
    let again = false;
    await w.trackExternalJob(() => { again = true; });
    expect(again).toBe(true);
  });

  it("stops waiting at deadline minus the safety margin", async () => {
    const w = mk();
    let finish!: () => void;
    const busy = w.trackExternalJob(() => new Promise<void>((r) => { finish = r; }));
    let ran = false;
    const late = w.trackExternalJob(() => { ran = true; }, { lockDeadline: Date.now() + 5000 });
    await vi.advanceTimersByTimeAsync(4000); // margin = min(1s, 500ms) => cutoff at 4500
    expect(w.expiredBeforeStart).toBe(0);
    await vi.advanceTimersByTimeAsync(600);
    await expect(late).resolves.toBeUndefined();
    expect(w.expiredBeforeStart).toBe(1);
    finish();
    await busy;
    expect(ran).toBe(false);
  });

  it("a slot granted before the lock expiry runs the handler", async () => {
    const w = mk();
    let finish!: () => void;
    const busy = w.trackExternalJob(() => new Promise<void>((r) => { finish = r; }));
    let ran = false;
    const onExpired = vi.fn();
    const ok = w.trackExternalJob(() => { ran = true; return "done"; }, { lockDeadline: Date.now() + 5000, onExpired });
    await vi.advanceTimersByTimeAsync(1000);
    finish();
    await busy;
    await expect(ok).resolves.toBe("done");
    expect(ran).toBe(true);
    expect(onExpired).not.toHaveBeenCalled();
  });

  it("an already-expired job is dropped without taking a slot", async () => {
    const w = mk();
    let ran = false;
    await expect(w.trackExternalJob(() => { ran = true; }, { lockDeadline: Date.now() - 1 })).resolves.toBeUndefined();
    expect(ran).toBe(false);
    expect((w as any).inFlight).toBe(0);
  });
});
