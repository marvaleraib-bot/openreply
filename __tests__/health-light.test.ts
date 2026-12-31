import { beforeEach, describe, expect, it, vi } from "vitest";

const { store, redis, queue } = vi.hoisted(() => {
  const store = new Map<string, string>();
  return {
    store,
    redis: {
      ping: vi.fn(async () => "PONG"),
      get: vi.fn(async (key: string) => store.get(key) ?? null),
      set: vi.fn(async (key: string, value: string) => {
        store.set(key, value);
      }),
    },
    queue: { getJobCounts: vi.fn(async () => ({ waiting: 0, active: 0 })) },
  };
});

vi.mock("@/lib/queue/client", () => ({
  getRedisConnection: () => redis,
  getDMQueue: () => queue,
}));
vi.mock("@/lib/db/client", () => {
  throw new Error("the light health check must not load the database client");
});

import { GET } from "@/app/api/health/light/route";
import {
  recordWorkerDatabaseCheck,
  recordWorkerHeartbeat,
} from "@/lib/ops/worker-health";

const HOUR = 60 * 60_000;

describe("GET /api/health/light", () => {
  beforeEach(async () => {
    vi.useRealTimers();
    store.clear();
    queue.getJobCounts.mockResolvedValue({ waiting: 0, active: 0 });
    await recordWorkerHeartbeat({ pid: 1 });
  });

  it("is ok when the worker last found the database up", async () => {
    await recordWorkerDatabaseCheck({ ok: true, intervalMs: HOUR });
    expect((await GET()).status).toBe(200);
  });

  it("fails when the worker last found the database down", async () => {
    await recordWorkerDatabaseCheck({ ok: false, intervalMs: HOUR });
    const response = await GET();
    expect(response.status).toBe(503);
    expect((await response.json()).checks.database.status).toBe("error");
  });

  it("fails when no database check was ever recorded", async () => {
    expect((await GET()).status).toBe(503);
  });

  it("stops trusting an old database check", async () => {
    vi.useFakeTimers();
    await recordWorkerDatabaseCheck({ ok: true, intervalMs: HOUR });
    vi.advanceTimersByTime(3 * HOUR);
    await recordWorkerHeartbeat({ pid: 1 });
    expect((await GET()).status).toBe(503);
  });

  it("fails without a heartbeat or with a stuck queue", async () => {
    await recordWorkerDatabaseCheck({ ok: true, intervalMs: HOUR });
    queue.getJobCounts.mockResolvedValue({ waiting: 100, active: 0 });
    expect((await GET()).status).toBe(503);
    queue.getJobCounts.mockResolvedValue({ waiting: 0, active: 0 });
    store.delete("health:worker:dm");
    expect((await GET()).status).toBe(503);
  });
});
