import { getRedisConnection } from "@/lib/queue/client";

const WORKER_HEALTH_KEY = "health:worker:dm";
const WORKER_DATABASE_KEY = "health:worker:database";
const WORKER_ALERTS_KEY = "alerts:worker:dm";
const WORKER_HEARTBEAT_TTL_SECONDS = 120;

export interface WorkerHeartbeat {
  status: "running";
  worker: "dm";
  pid: number;
  hostname?: string;
  startedAt?: string;
  checkedAt: string;
}

export interface WorkerHealth {
  healthy: boolean;
  heartbeat: WorkerHeartbeat | null;
  ageMs: number | null;
}

export interface WorkerAlert {
  level: "warning" | "error";
  message: string;
  jobId?: string;
  instagramAccountId?: string;
  commentId?: string;
  createdAt: string;
}

function parseJson<T>(value: string | null): T | null {
  if (!value) return null;
  try {
    return JSON.parse(value) as T;
  } catch {
    return null;
  }
}

export async function recordWorkerHeartbeat(
  heartbeat: Omit<WorkerHeartbeat, "checkedAt" | "status" | "worker">
) {
  const payload: WorkerHeartbeat = {
    ...heartbeat,
    status: "running",
    worker: "dm",
    checkedAt: new Date().toISOString(),
  };

  await getRedisConnection().set(
    WORKER_HEALTH_KEY,
    JSON.stringify(payload),
    "EX",
    WORKER_HEARTBEAT_TTL_SECONDS
  );
}

export async function getWorkerHealth(): Promise<WorkerHealth> {
  const heartbeat = parseJson<WorkerHeartbeat>(
    await getRedisConnection().get(WORKER_HEALTH_KEY)
  );

  if (!heartbeat) {
    return { healthy: false, heartbeat: null, ageMs: null };
  }

  const ageMs = Date.now() - new Date(heartbeat.checkedAt).getTime();
  return {
    healthy: ageMs <= WORKER_HEARTBEAT_TTL_SECONDS * 1000,
    heartbeat,
    ageMs,
  };
}

export interface WorkerDatabaseCheck {
  ok: boolean;
  /** How often the worker repeats the check, so a reader can tell a stale one. */
  intervalMs: number;
  checkedAt: string;
}

/**
 * The worker's last verdict on the database, kept in Redis so an uptime monitor
 * can learn about an outage without querying Postgres itself. On serverless
 * Postgres every query keeps the compute awake, and a five-minute monitor alone
 * is enough to stop it ever suspending.
 */
export async function recordWorkerDatabaseCheck(
  check: Omit<WorkerDatabaseCheck, "checkedAt">
) {
  const payload: WorkerDatabaseCheck = {
    ...check,
    checkedAt: new Date().toISOString(),
  };
  await getRedisConnection().set(WORKER_DATABASE_KEY, JSON.stringify(payload));
}

export async function getWorkerDatabaseHealth(): Promise<{
  healthy: boolean;
  check: WorkerDatabaseCheck | null;
}> {
  const check = parseJson<WorkerDatabaseCheck>(
    await getRedisConnection().get(WORKER_DATABASE_KEY)
  );
  if (!check) return { healthy: false, check: null };

  // Two missed checks means the sweep itself has stopped, so an old "ok" no
  // longer says anything about the database.
  const ageMs = Date.now() - new Date(check.checkedAt).getTime();
  const fresh = ageMs <= check.intervalMs * 2 + 5 * 60_000;
  return { healthy: check.ok && fresh, check };
}

export async function recordWorkerAlert(alert: Omit<WorkerAlert, "createdAt">) {
  const payload: WorkerAlert = {
    ...alert,
    createdAt: new Date().toISOString(),
  };

  const redis = getRedisConnection();
  await redis.lpush(WORKER_ALERTS_KEY, JSON.stringify(payload));
  await redis.ltrim(WORKER_ALERTS_KEY, 0, 24);
}

export async function getWorkerAlerts(limit = 10): Promise<WorkerAlert[]> {
  const values = await getRedisConnection().lrange(
    WORKER_ALERTS_KEY,
    0,
    Math.max(0, limit - 1)
  );

  return values
    .map((value) => parseJson<WorkerAlert>(value))
    .filter((value): value is WorkerAlert => Boolean(value));
}
