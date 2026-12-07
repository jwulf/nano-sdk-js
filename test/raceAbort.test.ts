import { test, expect } from "vitest";
import { raceAbort } from "../src/index";

test("raceAbort with an already-aborted signal still observes a late rejection", async () => {
  const unhandled: unknown[] = [];
  const onUnhandled = (e: unknown) => unhandled.push(e);
  process.on("unhandledRejection", onUnhandled);
  try {
    const ctl = new AbortController();
    ctl.abort();
    let rej!: (e: unknown) => void;
    const p = new Promise<number>((_, r) => { rej = r; });
    expect(await raceAbort(p, ctl.signal)).toBeNull();
    rej(new Error("late"));
    await new Promise((r) => setTimeout(r, 20));
    expect(unhandled).toEqual([]);
  } finally {
    process.off("unhandledRejection", onUnhandled);
  }
});
