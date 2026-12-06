// An explicit opts.env override must drive every Nano setting exactly like the
// upstream SDK's own config hydration (opts.env replaces process.env).
import { afterEach, describe, expect, it, vi } from "vitest";
import { _clearDetectionCache } from "../src/detect.js";
import { _resolveRetryPolicy, createCamundaClient } from "../src/index.js";
import { DEFAULT_JOB_COMMAND_RETRY } from "../src/transport.js";

const KEYS = ["CAMUNDA_SDK_HTTP_RETRY_MAX_ATTEMPTS", "CAMUNDA_SDK_HTTP_RETRY_BASE_DELAY_MS", "CAMUNDA_SDK_HTTP_RETRY_MAX_DELAY_MS", "CAMUNDA_FORCE_REST"];
afterEach(() => { for (const k of KEYS) delete process.env[k]; vi.unstubAllGlobals(); });

describe("opts.env override", () => {
  it("job-command retry policy reads opts.env", () => {
    const p = _resolveRetryPolicy({ env: { CAMUNDA_SDK_HTTP_RETRY_MAX_ATTEMPTS: "7", CAMUNDA_SDK_HTTP_RETRY_BASE_DELAY_MS: "11", CAMUNDA_SDK_HTTP_RETRY_MAX_DELAY_MS: "99" } } as any);
    expect(p).toEqual({ maxAttempts: 7, baseDelayMs: 11, maxDelayMs: 99 });
  });

  it("opts.env shadows process.env (no leakage)", () => {
    process.env.CAMUNDA_SDK_HTTP_RETRY_MAX_ATTEMPTS = "9";
    expect(_resolveRetryPolicy({ env: {} } as any)).toEqual(DEFAULT_JOB_COMMAND_RETRY);
    expect(_resolveRetryPolicy({} as any).maxAttempts).toBe(9);
  });

  it("opts.config still wins over opts.env", () => {
    const p = _resolveRetryPolicy({ config: { CAMUNDA_SDK_HTTP_RETRY_MAX_ATTEMPTS: 2 }, env: { CAMUNDA_SDK_HTTP_RETRY_MAX_ATTEMPTS: "7" } } as any);
    expect(p.maxAttempts).toBe(2);
  });

  it("CAMUNDA_FORCE_REST via opts.env skips detection", () => {
    _clearDetectionCache();
    const fetchSpy = vi.fn();
    vi.stubGlobal("fetch", fetchSpy);
    const c = createCamundaClient({
      config: { CAMUNDA_AUTH_STRATEGY: "NONE", CAMUNDA_REST_ADDRESS: "http://localhost:8080" },
      env: { CAMUNDA_FORCE_REST: "1" },
    } as any);
    expect(typeof c.createProcessInstance).toBe("function");
    expect(fetchSpy).not.toHaveBeenCalled();
  });
});
