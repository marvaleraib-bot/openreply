import { NextResponse } from "next/server";
import { checkQueue, checkRedis } from "@/lib/ops/health-checks";
import {
  getWorkerDatabaseHealth,
  getWorkerHealth,
} from "@/lib/ops/worker-health";

export const runtime = "nodejs";
export const dynamic = "force-dynamic";

/**
 * Health for frequent uptime monitors. Same as /api/health except that it never
 * queries Postgres: the database verdict is the one the worker last recorded in
 * Redis, so polling this does not keep a serverless database awake.
 */
export async function GET() {
  const [redis, queue, worker, database] = await Promise.all([
    checkRedis(),
    checkQueue(),
    getWorkerHealth().catch(() => ({
      healthy: false,
      heartbeat: null,
      ageMs: null,
    })),
    getWorkerDatabaseHealth().catch(() => ({ healthy: false, check: null })),
  ]);

  const healthy =
    redis.status === "ok" &&
    queue.status === "ok" &&
    worker.healthy &&
    database.healthy;

  return NextResponse.json(
    {
      status: healthy ? "ok" : "degraded",
      checks: {
        redis: redis.status,
        queue: queue.status,
        worker: worker.healthy ? "ok" : "error",
        database: {
          status: database.healthy ? "ok" : "error",
          checkedAt: database.check?.checkedAt ?? null,
        },
      },
    },
    { status: healthy ? 200 : 503 }
  );
}
