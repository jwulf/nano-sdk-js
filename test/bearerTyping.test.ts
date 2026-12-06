// Compile-time check (run by `npm run typecheck`): BEARER must be accepted by
// the public config type without casts.
import { describe, expect, it } from "vitest";
import type { createCamundaClient } from "../src/index.js";

type Opts = NonNullable<Parameters<typeof createCamundaClient>[0]>;

describe("bearer config typing", () => {
  it("accepts CAMUNDA_AUTH_STRATEGY=BEARER and CAMUNDA_BEARER_TOKEN", () => {
    const opts: Opts = { config: { CAMUNDA_AUTH_STRATEGY: "BEARER", CAMUNDA_BEARER_TOKEN: "t" } };
    expect(opts.config?.CAMUNDA_AUTH_STRATEGY).toBe("BEARER");
  });
  it("rejects unknown CAMUNDA_AUTH_STRATEGY values at compile time", () => {
    // @ts-expect-error -- not a valid strategy
    const bad: Opts = { config: { CAMUNDA_AUTH_STRATEGY: "BEARR" } };
    const ok: Opts = { config: { CAMUNDA_AUTH_STRATEGY: "OAUTH" } };
    expect(bad && ok).toBeTruthy();
  });
});
