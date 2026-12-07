// A drop-in JobWorker that drains jobs over the Falcon protocol. Mirrors the
// upstream JobWorker surface (close/stop/start) but receives pushed jobs instead
// of long-polling. Each handled job replenishes one credit, keeping demand at
// maxParallelJobs.
import { JobActionReceiptSymbol as JobActionReceipt } from "@camunda8/orchestration-cluster-api";
import type { FalconTransport, JobFrame } from "./transport.js";

export interface NanoJobWorkerConfig {
  jobType: string;
  workerName?: string;
  maxParallelJobs?: number;
  jobTimeoutMs?: number;
  fetchVariables?: string[];
  jobHandler: (job: any) => Promise<typeof JobActionReceipt> | typeof JobActionReceipt;
  autoStart?: boolean;
  /** Called whenever the worker's active transport changes (see {@link NanoJobWorker.activeTransport}). */
  onTransportChange?: (transport: ActiveTransport) => void;
}

/**
 * Which transport a worker is currently draining jobs over:
 * - `pending`: not yet bound (detection / Falcon connect in progress or retrying);
 * - `falcon`: subscribed over the Falcon WebSocket;
 * - `rest`: delegated to an upstream REST polling worker (auto-mode fallback).
 */
export type ActiveTransport = "pending" | "falcon" | "rest";

/** Minimal surface of the upstream REST JobWorker used as a fallback. */
interface RestWorkerLike {
  stop?: () => void;
}

export class NanoJobWorker {
  private transport: FalconTransport | null;
  private cfg: NanoJobWorkerConfig;
  private credits: number;
  /** @internal Grace before a queued REST job reclaims an unused Falcon reservation. */
  static RESERVATION_RECLAIM_MS = 1000;
  /** @internal Margin before a REST job's lock deadline: min(1s, 10% of the remaining lock). */
  static lockSafetyMargin(remainingMs: number): number {
    return Math.min(1000, Math.max(0, remainingMs) * 0.1);
  }
  /** REST jobs dropped because their lock expired before a shared slot was free. */
  expiredBeforeStart = 0;
  /** Jobs received and not yet settled (handler running or command awaiting ack). */
  private inFlight = 0;
  private stopped = false;
  /** A start() was requested while transport was still null; replay it on bind. */
  private startRequested = false;
  /**
   * Shared in-flight (then settled) subscription attempt. Racing start() /
   * bindTransport() calls await this same promise so they subscribe at most
   * once, yet all observe a rejection if transport.subscribe() fails. Reset to
   * null on failure (so a later start() can retry) and on stop().
   */
  private subscribePromise: Promise<void> | null = null;
  /** Terminal initialization failure (e.g. NanoAuthError); start() rejects with it. */
  private initError: unknown = null;
  /**
   * True once the transport has read our live free slots for the current
   * subscription (i.e. the subscribe frame carrying them was built). Until
   * then a freed slot is already counted by that initial read, so release()
   * must not also grant it as an incremental credit (double-count). Reset by
   * stop().
   */
  private creditsSynced = false;
  /** REST-delivered jobs waiting for a free shared slot (see trackExternalJob). */
  private slotWaiters: Array<() => void> = [];
  /**
   * Slots offered to Falcon (initial snapshot + granted credits) that have not
   * yet been used by a pushed job. REST admission counts them as taken, so a
   * REST delivery can never consume a slot the gateway may still push into.
   */
  private falconOutstanding = 0;
  /**
   * Falcon credits reclaimed for REST jobs that the gateway still holds. The
   * next freed slot repays one instead of granting a new credit, so a reclaim
   * never permanently widens the gateway's credit window. Reset whenever a
   * fresh subscription snapshot (or stop) re-bases the window.
   */
  private reclaimedDebt = 0;
  /**
   * Reclaimed credits the gateway later used to push a job (an overcommit).
   * The next freed slot is simply dropped (no grant, no reservation), bringing
   * the window back to maxParallelJobs.
   */
  private overcommitDebt = 0;
  /** @internal Lifecycle listeners (registry bookkeeping for wrapped clients). */
  private lifecycle: { onStop?: () => void; onStart?: () => void } = {};
  private active: ActiveTransport = "pending";
  private restWorker: RestWorkerLike | null = null;
  /** Aborted by stop(); replaced by the next start(). Cancels pending connect/backoff waits. */
  private stopCtl = new AbortController();
  /** Called by start() while no transport is bound, to (re)drive initialization. */
  private restartHook: (() => void) | null = null;
  readonly jobType: string;
  readonly name: string;

  /** The transport this worker currently drains jobs over. */
  get activeTransport(): ActiveTransport {
    return this.active;
  }

  /** True once stop()/close() was called (and no later start()). */
  get isStopped(): boolean {
    return this.stopped;
  }

  /** @internal Aborted when this worker is stopped (fresh signal after each start()). */
  get stopSignal(): AbortSignal {
    return this.stopCtl.signal;
  }

  /** @internal Register the initializer to resume when start() finds no bound transport. */
  setRestartHook(hook: (() => void) | null): void {
    this.restartHook = hook;
  }

  /** @internal Observe stop()/start() so an owner registry can drop stopped workers. */
  setLifecycleHooks(hooks: { onStop?: () => void; onStart?: () => void }): void {
    this.lifecycle = hooks;
  }

  /** @internal Record the active transport and notify the listener on change. */
  setActiveTransport(t: ActiveTransport): void {
    if (this.active === t) return;
    this.active = t;
    try {
      this.cfg.onTransportChange?.(t);
    } catch (err) {
      // eslint-disable-next-line no-console
      console.warn(`[@nanobpm/sdk] onTransportChange listener threw:`, err);
    }
  }

  /**
   * @internal Delegate job draining to an upstream REST worker (auto-mode
   * fallback). Passing null stops and detaches the current REST worker (e.g.
   * when the worker moves back to Falcon).
   */
  attachRestWorker(rest: RestWorkerLike | null): void {
    if (this.restWorker && this.restWorker !== rest) {
      try { this.restWorker.stop?.(); } catch { /* ignore */ }
    }
    this.restWorker = rest;
    if (rest) this.setActiveTransport("rest");
  }

  /** @internal True while an upstream REST worker drains jobs for this worker. */
  get hasRestWorker(): boolean {
    return this.restWorker !== null;
  }

  constructor(transport: FalconTransport | null, cfg: NanoJobWorkerConfig) {
    this.transport = transport;
    this.cfg = cfg;
    this.jobType = cfg.jobType;
    this.credits = cfg.maxParallelJobs ?? 10;
    this.name = cfg.workerName || `worker-${cfg.jobType}`;
    if (cfg.autoStart !== false) void this.start();
  }

  /**
   * Bind the transport after async Nano detection. If a start() was requested
   * before the transport was available, honour it now (subscribing exactly once).
   */
  bindTransport(transport: FalconTransport): void {
    this.transport = transport;
    // Fire-and-forget replay: swallow the rejection on this path so it is not an
    // unhandled rejection. The shared subscribePromise still rejects, so any
    // start() awaiting it observes the failure (and resets for a later retry).
    if (this.startRequested && !this.stopped) void this.subscribe().catch(() => {});
  }

  /**
   * Begin draining jobs. Null-safe and idempotent:
   * - If the transport is not yet bound, the request is deferred and replayed by
   *   bindTransport() once it is — no null dereference.
   * - Duplicate calls (e.g. proxy self-start plus an eager caller start) result
   *   in a single subscription.
   */
  /** Record a terminal initialization failure so start() rejects with it. */
  failInit(err: unknown): void {
    this.initError = err;
  }

  async start(): Promise<void> {
    if (this.initError) throw this.initError;
    if (this.restartHook) {
      // A transport closed by a terminal auth failure must make (re)start reject
      // synchronously, exactly as for unwrapped workers, instead of resolving
      // and surfacing the error only later via failInit.
      const authErr = this.transport?.terminalAuthError;
      if (authErr) {
        this.subscribePromise = null;
        throw authErr;
      }
      // Wrapped workers always (re)start through the initializer, which retries
      // until subscribed. This includes a stopped worker that was on Falcon:
      // a single direct subscribe attempt here would bypass the retry/fallback
      // loop and, on failure, leave it idle while still reporting "falcon".
      this.resetForStart();
      this.restartHook();
      return;
    }
    return this.startInternal();
  }

  private resetForStart(): void {
    this.stopped = false;
    this.startRequested = true;
    this.lifecycle.onStart?.();
    if (this.stopCtl.signal.aborted) this.stopCtl = new AbortController();
  }

  /** @internal start() without delegating to the restart hook (used by the initializer). */
  async startInternal(): Promise<void> {
    if (this.initError) throw this.initError;
    this.resetForStart();
    if (this.transport === null) {
      // Deferred until bindTransport(). Resume the initializer if it already
      // exited (e.g. a stopped REST-fallback worker being restarted).
      this.restartHook?.();
      return;
    }
    // A transport whose reconnect hit a terminal auth failure is closed for
    // good: a (re)start must reject, not resolve from a stale subscription.
    const authErr = this.transport.terminalAuthError;
    if (authErr) {
      this.subscribePromise = null;
      throw authErr;
    }
    await this.subscribe();
  }

  private subscribe(): Promise<void> {
    if (this.stopped || this.transport === null) return Promise.resolve();
    // Share a single in-flight promise so racing callers coalesce onto one
    // attempt instead of relying on a synchronous flag set before the await.
    if (this.subscribePromise !== null) return this.subscribePromise;
    const attempt: Promise<void> = this.transport
      .subscribe({
        jobType: this.jobType,
        worker: this.name,
        credits: this.credits,
        availableCredits: () => {
          this.creditsSynced = true;
          const free = Math.max(0, this.credits - this.inFlight);
          this.falconOutstanding = free;
          this.reclaimedDebt = 0;
          // Slots already overcommitted must not be re-granted when they free.
          this.overcommitDebt = Math.max(0, this.inFlight - this.credits);
          return free;
        },
        timeoutMs: this.cfg.jobTimeoutMs ?? 60_000,
        fetchVariables: this.cfg.fetchVariables ?? null,
        onJob: (raw) => void this.dispatch(raw),
      })
      .catch((err) => {
        // Do not wedge the worker as "subscribed" on failure: clear the shared
        // promise so a later start() can retry, and rethrow so awaiting callers
        // (including the proxy's fallback-to-REST catch) observe the error.
        // The snapshot (if taken) was never honoured: un-reserve it.
        // Only the current attempt owns the credit accounting: a late
        // rejection from an attempt superseded by stop() + restart must not
        // wipe the new subscription's state (stop() already reset it).
        if (this.subscribePromise === attempt) {
          this.creditsSynced = false;
          this.falconOutstanding = 0;
          this.reclaimedDebt = 0;
          this.overcommitDebt = 0;
          this.subscribePromise = null;
          this.admitWaiters();
        }
        throw err;
      })
      .then(() => {
        // Direct (unwrapped) workers publish Falcon themselves once subscribed;
        // wrapped workers (restartHook set) leave promotion to the wrapper.
        // Skip attempts cancelled by stop() (or superseded by a later start()).
        if (this.restartHook === null && !this.stopped && this.subscribePromise === attempt) {
          this.setActiveTransport("falcon");
        }
      });
    this.subscribePromise = attempt;
    return attempt;
  }

  /**
   * Free one job slot: decrement the in-flight count and return the credit to
   * the server. Called exactly once per job, and only after its command has
   * settled (acked, finally rejected, or outcome unknown) — never on send — so
   * the work this worker tracks stays bounded by maxParallelJobs. A timed-out
   * command (outcome unknown) has released its slot while Nano may still be
   * processing it, so Nano-side unacknowledged commands can briefly exceed it.
   */
  private release(): void {
    // Hand the freed slot directly to one queued REST-delivered job: the slot
    // stays counted in inFlight and no credit is returned to Falcon, so a
    // promotion with a queued REST job can never exceed maxParallelJobs.
    const next = this.slotWaiters.shift();
    if (next) {
      next();
      return;
    }
    this.inFlight = Math.max(0, this.inFlight - 1);
    // After stop() the gateway must not be offered more work: a pushed job
    // would be silently dropped (there is no local handler any more).
    // Before the subscription has read its initial free slots (e.g. during a
    // restart's pending connect), the freed slot is counted by that read, so
    // granting here too would let the gateway exceed maxParallelJobs.
    if (!this.stopped && this.creditsSynced && this.reclaimedDebt > 0) {
      // The gateway still holds a credit we reclaimed for a REST job: this
      // freed slot repays it (it becomes a Falcon reservation again) instead
      // of granting a new credit, keeping the window at maxParallelJobs.
      this.reclaimedDebt -= 1;
      this.falconOutstanding += 1;
      return;
    }
    if (!this.stopped && this.creditsSynced && this.overcommitDebt > 0) {
      this.overcommitDebt -= 1;
      return;
    }
    if (!this.stopped && this.creditsSynced) {
      // Never let a credit-send failure (e.g. a dead socket) escape: release()
      // runs in the action's `finally`, so a throw here would replace the
      // command's own outcome (e.g. JobCommandOutcomeUnknownError).
      try {
        this.transport?.grantCredits(this.jobType, 1);
        this.falconOutstanding += 1;
      } catch (err) {
        // eslint-disable-next-line no-console
        console.warn(`[@nanobpm/sdk] failed to return job credit for '${this.jobType}':`, err);
      }
    }
  }

  /**
   * @internal Run a job delivered by another transport (the REST fallback)
   * inside this worker's slot accounting, so both transports share one
   * maxParallelJobs budget.
   */
  async trackExternalJob<T>(
    run: (track: (p: unknown) => void) => T | Promise<T>,
    opts: { lockDeadline?: number; onExpired?: () => unknown } = {},
  ): Promise<T | undefined> {
    // Job actions (complete/fail/...) the handler starts but does not await
    // still hold the slot until they settle, so a free credit is never
    // advertised while a REST command is pending.
    const pending = new Set<PromiseLike<unknown>>();
    const track = (p: unknown): void => {
      if (p && typeof (p as any).then === "function") {
        const pl = p as PromiseLike<unknown>;
        pending.add(pl);
        pl.then(() => pending.delete(pl), () => pending.delete(pl));
      }
    };
    // The REST job's lock expires at lockDeadline; past (deadline - margin) the
    // broker may re-activate it elsewhere, so the handler must never start.
    const deadline = opts.lockDeadline;
    const cutoff = typeof deadline === "number" && Number.isFinite(deadline)
      ? deadline - NanoJobWorker.lockSafetyMargin(deadline - Date.now())
      : Infinity;
    const expire = (): undefined => {
      // eslint-disable-next-line no-console
      console.warn(`[@nanobpm/sdk] REST job for '${this.jobType}' expired before a slot was free; dropped (it will re-activate).`);
      this.expiredBeforeStart += 1;
      try {
        const r = opts.onExpired?.();
        if (r && typeof (r as any).catch === "function") (r as Promise<unknown>).catch(() => undefined);
      } catch { /* ignore */ }
      return undefined;
    };
    if (Date.now() >= cutoff) return expire();
    // Admission control: a restarted REST delegate starts with a full local
    // budget while handlers from the previous delegate (or Falcon) may still
    // hold slots, so wait for a free shared slot before running.
    if (this.inFlight + this.falconOutstanding >= this.credits || this.slotWaiters.length > 0) {
      // release() transfers its slot to us (inFlight already counts it).
      const admitted = await new Promise<boolean>((r) => {
        let timer: ReturnType<typeof setTimeout> | undefined;
        let lockTimer: ReturnType<typeof setTimeout> | undefined;
        const clear = () => { if (timer) clearTimeout(timer); if (lockTimer) clearTimeout(lockTimer); };
        const admit = () => { clear(); r(true); };
        this.slotWaiters.push(admit);
        // Never wait past the lock deadline: give up the queue position (no
        // slot was taken) and drop the job locally.
        if (cutoff !== Infinity) {
          lockTimer = setTimeout(() => {
            const i = this.slotWaiters.indexOf(admit);
            if (i < 0) return;
            this.slotWaiters.splice(i, 1);
            clear();
            r(false);
          }, Math.max(0, cutoff - Date.now()));
        }
        // An unused Falcon reservation must not strand an already-activated REST
        // job until its lock expires (nothing would release it if Falcon never
        // delivers). After a short grace, reclaim one reservation if a real slot
        // is free. Falcon still holds that credit, so a late Falcon delivery can
        // transiently exceed maxParallelJobs by the number of reclaimed slots
        // (reclaimedDebt suppresses the replacement grant, so it never persists);
        // that bounded overcommit is preferable to a stalled activated job.
        if (this.inFlight < this.credits) {
          timer = setTimeout(() => {
            const i = this.slotWaiters.indexOf(admit);
            if (i < 0 || this.inFlight >= this.credits) return;
            this.slotWaiters.splice(i, 1);
            this.falconOutstanding = Math.max(0, this.falconOutstanding - 1);
            if (this.creditsSynced) this.reclaimedDebt += 1;
            this.inFlight += 1;
            clear();
            r(true);
          }, NanoJobWorker.RESERVATION_RECLAIM_MS);
        }
      });
      if (!admitted) return expire();
      if (Date.now() >= cutoff) {
        // Granted too late (e.g. timers delayed): hand the slot back unused.
        this.release();
        return expire();
      }
    } else {
      this.inFlight += 1;
    }
    try {
      return await run(track);
    } finally {
      while (pending.size > 0) await Promise.allSettled([...pending]);
      this.release();
    }
  }

  /** Admit queued REST jobs into slots freed by dropping Falcon reservations. */
  private admitWaiters(): void {
    while (this.slotWaiters.length > 0 && this.inFlight + this.falconOutstanding < this.credits) {
      this.inFlight += 1;
      this.slotWaiters.shift()!();
    }
  }

  private enrich(raw: JobFrame) {
    // A job takes exactly one action; the first one owns the slot.
    let acted: Promise<void> | null = null;
    // The promise handed back to the handler is observed here (a no-op catch)
    // so a handler that fires an action without awaiting it never causes an
    // unhandled rejection; callers that await it still see the rejection.
    const observed = (q: Promise<typeof JobActionReceipt>) => {
      q.catch(() => undefined);
      return q;
    };
    const act = (run: () => Promise<void> | void): Promise<typeof JobActionReceipt> => {
      if (acted) return observed(acted.then(() => JobActionReceipt));
      const p = (async () => {
        try {
          await run();
        } finally {
          this.release();
        }
      })();
      acted = p;
      return observed(p.then(() => JobActionReceipt));
    };
    const job = {
      ...raw,
      complete: (variables: Record<string, unknown> = {}) =>
        act(() => this.transport?.completeJob(raw.jobKey, variables)),
      fail: (reason: { errorMessage?: string; retries?: number } = {}) =>
        act(() => this.transport?.failJob(raw.jobKey, reason.retries, reason.errorMessage)),
      error: (e: { errorCode: string; errorMessage?: string }) =>
        act(() => this.transport?.throwError(raw.jobKey, e.errorCode, e.errorMessage)),
      ignore: () => act(() => undefined),
    };
    return { job, hasActed: () => acted !== null, settled: () => acted };
  }

  private async dispatch(raw: JobFrame): Promise<void> {
    if (this.stopped) return;
    this.inFlight += 1;
    if (this.falconOutstanding === 0 && this.reclaimedDebt > 0) {
      // Falcon pushed into a credit we had reclaimed: it is now consumed.
      this.reclaimedDebt -= 1;
      this.overcommitDebt += 1;
    }
    this.falconOutstanding = Math.max(0, this.falconOutstanding - 1);
    const { job, hasActed, settled } = this.enrich(raw);
    try {
      await this.cfg.jobHandler(job);
    } catch (err) {
      if (!hasActed()) {
        // Handler threw before acting: fail the job (acked like any command).
        const retries = typeof raw.retries === "number" ? Math.max(0, raw.retries - 1) : 0;
        await job.fail({ retries, errorMessage: String((err as Error)?.message ?? err) }).catch((e) => {
          // eslint-disable-next-line no-console
          console.error(`[@nanobpm/sdk] failJob for ${raw.jobKey} did not succeed:`, e);
        });
        return;
      }
      // eslint-disable-next-line no-console
      console.error(`[@nanobpm/sdk] job handler for ${raw.jobKey} threw:`, err);
    }
    if (!hasActed()) {
      // Handler returned without acting: free the slot so the worker keeps draining.
      await job.ignore();
      return;
    }
    // Make sure the slot is only released after the ack, and never leak an
    // unhandled rejection when the handler didn't await its own command.
    await settled()?.catch((e) => {
      // eslint-disable-next-line no-console
      console.error(`[@nanobpm/sdk] job command for ${raw.jobKey} did not succeed:`, e);
    });
  }

  stop(): void {
    this.stopped = true;
    this.startRequested = false;
    this.subscribePromise = null;
    this.creditsSynced = false;
    this.falconOutstanding = 0;
    this.reclaimedDebt = 0;
    this.overcommitDebt = 0;
    this.lifecycle.onStop?.();
    this.transport?.unsubscribe(this.jobType);
    this.stopCtl.abort();
    if (this.restWorker) {
      try { this.restWorker.stop?.(); } catch { /* ignore */ }
      this.restWorker = null;
    }
    // Already-delivered REST jobs waiting only on Falcon reservations may run.
    this.admitWaiters();
  }
  close(): void {
    this.stop();
  }
}
