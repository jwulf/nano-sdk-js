// REST-fallback jobs share the worker's maxParallelJobs budget, so promotion to
// Falcon while a REST job is still running never exceeds the limit.
import { describe, expect, it } from "vitest";
import { NanoJobWorker } from "../src/nanoWorker.js";

describe("shared slot accounting across transports", () => {
  it("a Falcon subscription made during an in-flight REST job offers only the free slots", async () => {
    let offered = -1;
    const fake: any = {
      terminalAuthError: null,
      subscribe: async (s: any) => { offered = s.availableCredits(); },
      unsubscribe: () => undefined,
      grantCredits: () => undefined,
    };
    const w = new NanoJobWorker(null, { jobType: "j", maxParallelJobs: 1, jobHandler: async () => undefined as any, autoStart: false });
    let finish!: () => void;
    const rest = w.trackExternalJob(() => new Promise<void>((r) => { finish = r; }));
    w.bindTransport(fake);
    await w.startInternal();
    expect(offered).toBe(0);
    finish();
    await rest;
  });

  it("a finished REST job returns its slot to the Falcon subscription", async () => {
    const grants: number[] = [];
    const fake: any = {
      terminalAuthError: null,
      subscribe: async (s: any) => { s.availableCredits(); },
      unsubscribe: () => undefined,
      grantCredits: (_t: string, n: number) => grants.push(n),
    };
    const w = new NanoJobWorker(null, { jobType: "j", maxParallelJobs: 1, jobHandler: async () => undefined as any, autoStart: false });
    let finish!: () => void;
    const rest = w.trackExternalJob(() => new Promise<void>((r) => { finish = r; }));
    w.bindTransport(fake);
    await w.startInternal();
    finish();
    await rest;
    expect(grants).toEqual([1]);
  });

  it("an unawaited REST job action holds the slot until it settles", async () => {
    const grants: number[] = [];
    const fake: any = {
      terminalAuthError: null,
      subscribe: async (s: any) => { s.availableCredits(); },
      unsubscribe: () => undefined,
      grantCredits: (_t: string, n: number) => grants.push(n),
    };
    const w = new NanoJobWorker(null, { jobType: "j", maxParallelJobs: 1, jobHandler: async () => undefined as any, autoStart: false });
    let settle!: () => void;
    const action = new Promise<void>((r) => { settle = r; });
    const rest = w.trackExternalJob((track) => { track(action); return "done"; });
    w.bindTransport(fake);
    await w.startInternal();
    await new Promise((r) => setTimeout(r, 10));
    expect(grants).toEqual([]);
    settle();
    expect(await rest).toBe("done");
    expect(grants).toEqual([1]);
  });

  it("a REST job from a restarted delegate waits for a slot held by the previous delegate", async () => {
    const w = new NanoJobWorker(null, { jobType: "j", maxParallelJobs: 1, jobHandler: async () => undefined as any, autoStart: false });
    let finish!: () => void;
    const first = w.trackExternalJob(() => new Promise<void>((r) => { finish = r; }));
    let secondRan = false;
    const second = w.trackExternalJob(() => { secondRan = true; });
    await new Promise((r) => setTimeout(r, 10));
    expect(secondRan).toBe(false);
    finish();
    await first;
    await second;
    expect(secondRan).toBe(true);
  });

  it("a slot freed to a queued REST job is not also granted to Falcon", async () => {
    const grants: number[] = [];
    const fake: any = {
      terminalAuthError: null,
      subscribe: async (s: any) => { s.availableCredits(); },
      unsubscribe: () => undefined,
      grantCredits: (_t: string, n: number) => grants.push(n),
    };
    const w = new NanoJobWorker(null, { jobType: "j", maxParallelJobs: 1, jobHandler: async () => undefined as any, autoStart: false });
    let finish1!: () => void;
    let finish2!: () => void;
    const first = w.trackExternalJob(() => new Promise<void>((r) => { finish1 = r; }));
    const second = w.trackExternalJob(() => new Promise<void>((r) => { finish2 = r; }));
    w.bindTransport(fake);
    await w.startInternal();
    finish1();
    await first;
    await new Promise((r) => setTimeout(r, 0));
    expect(grants).toEqual([]);
    finish2();
    await second;
    expect(grants).toEqual([1]);
  });

  it("a REST delivery after the Falcon snapshot waits for a slot offered to Falcon", async () => {
    let sub: any;
    const fake: any = {
      terminalAuthError: null,
      subscribe: async (s: any) => { sub = s; s.availableCredits(); },
      unsubscribe: () => undefined,
      grantCredits: () => undefined,
    };
    let falconDone!: () => void;
    const w = new NanoJobWorker(null, {
      jobType: "j", maxParallelJobs: 1, autoStart: false,
      jobHandler: (job: any) => new Promise<void>((r) => { falconDone = () => { void job.complete().then(() => r()); }; }) as any,
    });
    fake.completeJob = async () => undefined;
    w.bindTransport(fake);
    await w.startInternal();
    let restRan = false;
    const rest = w.trackExternalJob(() => { restRan = true; });
    await new Promise((r) => setTimeout(r, 10));
    expect(restRan).toBe(false);
    sub.onJob({ jobKey: "1", retries: 3 });
    await new Promise((r) => setTimeout(r, 0));
    falconDone();
    await rest;
    expect(restRan).toBe(true);
  });

  it("a failed Falcon subscribe releases its reservation to queued REST jobs", async () => {
    const fake: any = {
      terminalAuthError: null,
      subscribe: async (s: any) => { s.availableCredits(); throw new Error("boom"); },
      unsubscribe: () => undefined,
      grantCredits: () => undefined,
    };
    const w = new NanoJobWorker(null, { jobType: "j", maxParallelJobs: 1, jobHandler: async () => undefined as any, autoStart: false });
    w.bindTransport(fake);
    await expect(w.startInternal()).rejects.toThrow("boom");
    let ran = false;
    await w.trackExternalJob(() => { ran = true; });
    expect(ran).toBe(true);
  });
  it("a late rejection from a superseded subscribe attempt keeps the restarted attempt's credit accounting", async () => {
    let failOld!: (e: Error) => void;
    const oldT: any = {
      terminalAuthError: null,
      subscribe: () => new Promise<void>((_r, rej) => { failOld = rej; }),
      unsubscribe: () => undefined,
      grantCredits: () => undefined,
    };
    const grants: number[] = [];
    const newT: any = {
      terminalAuthError: null,
      subscribe: async (s: any) => { s.availableCredits(); },
      unsubscribe: () => undefined,
      grantCredits: (_j: string, n: number) => { grants.push(n); },
    };
    const w = new NanoJobWorker(null, { jobType: "j", maxParallelJobs: 1, jobHandler: async () => undefined as any, autoStart: false });
    w.bindTransport(oldT);
    const old = w.startInternal();
    w.stop();
    w.bindTransport(newT);
    await w.startInternal();
    failOld(new Error("stale"));
    await expect(old).rejects.toThrow("stale");
    expect((w as any).creditsSynced).toBe(true);
    expect((w as any).falconOutstanding).toBe(1);
    expect((w as any).subscribePromise).not.toBeNull();
  });
  it("a REST job queued behind an unused Falcon reservation reclaims it after a grace", async () => {
    const prev = NanoJobWorker.RESERVATION_RECLAIM_MS;
    NanoJobWorker.RESERVATION_RECLAIM_MS = 20;
    try {
      const fake: any = {
        terminalAuthError: null,
        subscribe: async (s: any) => { s.availableCredits(); },
        unsubscribe: () => undefined,
        grantCredits: () => undefined,
      };
      const w = new NanoJobWorker(null, { jobType: "j", maxParallelJobs: 1, jobHandler: async () => undefined as any, autoStart: false });
      w.bindTransport(fake);
      await w.startInternal(); // the single slot is now reserved for Falcon
      let ran = false;
      const rest = w.trackExternalJob(() => { ran = true; });
      await new Promise((r) => setTimeout(r, 5));
      expect(ran).toBe(false);
      await rest; // Falcon never delivers: the reservation is reclaimed
      expect(ran).toBe(true);
    } finally {
      NanoJobWorker.RESERVATION_RECLAIM_MS = prev;
    }
  });

  const reclaimSetup = async () => {
    const grants: number[] = [];
    let sub: any;
    const fake: any = {
      terminalAuthError: null,
      subscribe: async (s: any) => { sub = s; s.availableCredits(); },
      unsubscribe: () => undefined,
      grantCredits: (_t: string, n: number) => grants.push(n),
      completeJob: async () => undefined,
    };
    const w = new NanoJobWorker(null, { jobType: "j", maxParallelJobs: 1, jobHandler: async (job: any) => job.complete(), autoStart: false });
    w.bindTransport(fake);
    await w.startInternal();
    return { w, grants, sub: () => sub };
  };

  it("a reclaimed credit is not re-granted when the REST job finishes (no persistent overcommit)", async () => {
    const prev = NanoJobWorker.RESERVATION_RECLAIM_MS;
    NanoJobWorker.RESERVATION_RECLAIM_MS = 10;
    try {
      const { w, grants, sub } = await reclaimSetup();
      await w.trackExternalJob(() => undefined);
      expect(grants).toEqual([]); // gateway still holds the reclaimed credit
      // Falcon later uses that credit; its completion returns exactly one.
      sub().onJob({ jobKey: "1", retries: 3 });
      await new Promise((r) => setTimeout(r, 5));
      expect(grants).toEqual([1]);
    } finally {
      NanoJobWorker.RESERVATION_RECLAIM_MS = prev;
    }
  });

  it("a late Falcon push into a reclaimed credit is repaid by dropping one grant", async () => {
    const prev = NanoJobWorker.RESERVATION_RECLAIM_MS;
    NanoJobWorker.RESERVATION_RECLAIM_MS = 10;
    try {
      const { w, grants, sub } = await reclaimSetup();
      let finish!: () => void;
      const rest = w.trackExternalJob(() => new Promise<void>((r) => { finish = r; }));
      await new Promise((r) => setTimeout(r, 20)); // reclaimed
      sub().onJob({ jobKey: "1", retries: 3 }); // overcommit: 2 in flight
      await new Promise((r) => setTimeout(r, 5));
      finish();
      await rest;
      // Two slots freed, but the window must return to 1 credit, not 2.
      expect(grants).toEqual([1]);
    } finally {
      NanoJobWorker.RESERVATION_RECLAIM_MS = prev;
    }
  });
});
