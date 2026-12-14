import { afterEach, describe, expect, it, vi } from "vitest";
import { startCron } from "../app";

// A timer can fire a millisecond before its target by the wall clock, and
// the clock can reach the target while the scheduler works out the next
// run. croner 10 then aimed that next run a day ahead and skipped the run
// it was waiting for, silently, for any cron that had not yet run in the
// process: a deploy's restart cost three daily jobs their run (14 Dec 2026).

const RealDate = Date;
const TARGET = RealDate.parse("2026-12-14T15:00:00.000Z"); // 02:00 Sydney

let wallClock = 0;
let clockReachesTargetAfterOneRead = false;

class WallClockDate extends RealDate {
  constructor(...args: unknown[]) {
    if (args.length > 0) {
      super(...(args as [string]));
      return;
    }
    super(wallClock);
    if (clockReachesTargetAfterOneRead) {
      clockReachesTargetAfterOneRead = false;
      wallClock = TARGET;
    }
  }

  static override now(): number {
    return new WallClockDate().getTime();
  }
}

afterEach(() => {
  vi.useRealTimers();
  vi.unstubAllGlobals();
});

describe("startCron", () => {
  it("runs a cron's first run when its timer fires a millisecond early", async () => {
    vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout"] });
    vi.stubGlobal("Date", WallClockDate);
    wallClock = TARGET - 20_000;

    const handler = vi.fn();
    const job = startCron(
      {
        name: "risk:recalculate-org",
        pattern: "0 2 * * *",
        options: { timezone: "Australia/Sydney" },
        handler,
      },
      { tryLock: async () => true },
    );

    wallClock = TARGET - 1;
    clockReachesTargetAfterOneRead = true;
    await vi.advanceTimersByTimeAsync(20_000);
    expect(handler).not.toHaveBeenCalled();
    await vi.advanceTimersByTimeAsync(60_000);
    job.stop();

    expect(handler).toHaveBeenCalledTimes(1);
  });
});
