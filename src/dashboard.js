import { timingSafeEqual } from "node:crypto";
import { Client } from "pg";

const dashboardOrigin = "https://kanban-dashboard-a7bce2.gitlab.io";
const urlBase = "/api/postgres/machine/";
const boardStatusPath = urlBase + "getPostgresCurrentBoardStatus";
const rawReadingsPath = "/api/hk/latest";
const emptyRoutes = new Set([
  "getPostgresMachineCurrentStatus",
  "getPostgresRemaining",
  "getMeterByDivisionShiftAndDate",
  "getMeterByShiftAndDate",
  "getFirstIdlingTime",
  "getMachineStatusLog",
  "getDownTime",
].map(name => urlBase + name));
const encoder = new TextEncoder();

async function validBearer(provided, token) {
  if (!provided?.startsWith("Bearer ") || provided.length > 512) return false;
  const [actual, expected] = await Promise.all([
    crypto.subtle.digest("SHA-256", encoder.encode(provided.slice(7))),
    crypto.subtle.digest("SHA-256", encoder.encode(token)),
  ]);
  return timingSafeEqual(new Uint8Array(actual), new Uint8Array(expected));
}

async function latestReading(env) {
  const db = new Client({
    connectionString: env.HYPERDRIVE.connectionString,
    connectionTimeoutMillis: 8000,
    query_timeout: 8000,
  });
  try {
    await db.connect();
    const { rows } = await db.query(`
      SELECT machine, client_id, ingested_at AS last_updated_time,
             payload->>'read_status' AS read_status,
             payload->'registers' AS registers,
             jsonb_build_object(
               'A73', payload->'A73',
               'C307', payload->'C307',
               'T300', payload->'T300',
               'C305', payload->'C305',
               'C2', payload->'C2',
               'C314', payload->'C314'
             ) AS readings
      FROM hk_mqtt.latest
      WHERE client_id = $1`, [env.DASHBOARD_TEST_CLIENT_ID || "hk_board1"]);
    return rows;
  } finally {
    await db.end();
  }
}

export async function handleDashboardRequest(request, env) {
  const path = new URL(request.url).pathname;
  if (path !== boardStatusPath && path !== rawReadingsPath && !emptyRoutes.has(path)) {
    return Response.json({ error: "not_found" }, { status: 404 });
  }

  const headers = { "Cache-Control": "no-store", Vary: "Origin" };
  const origin = request.headers.get("Origin");
  const allowedOrigin = env.DASHBOARD_TEST_ORIGIN || dashboardOrigin;
  if (origin && origin !== allowedOrigin) {
    return Response.json({ error: "origin_not_allowed" }, { status: 403, headers });
  }
  if (origin) headers["Access-Control-Allow-Origin"] = origin;
  if (request.method === "OPTIONS") {
    return new Response(null, {
      status: 204,
      headers: {
        ...headers,
        "Access-Control-Allow-Methods": "GET, OPTIONS",
        "Access-Control-Allow-Headers": "Authorization",
      },
    });
  }
  if (request.method !== "GET") {
    return Response.json({ error: "method_not_allowed" }, {
      status: 405,
      headers: { ...headers, Allow: "GET, OPTIONS" },
    });
  }

  const token = env.DASHBOARD_READ_TOKEN;
  if (typeof token !== "string" || token.trim().length === 0 || !env.HYPERDRIVE?.connectionString) {
    return Response.json({ error: "test_api_not_configured" }, { status: 503, headers });
  }
  if (!await validBearer(request.headers.get("Authorization"), token)) {
    return Response.json({ error: "unauthorized" }, { status: 401, headers });
  }
  if (emptyRoutes.has(path)) return Response.json([], { headers });

  try {
    const rows = await latestReading(env);
    const payload = path === rawReadingsPath ? rows : rows.map(row => ({
      machine: row.machine,
      machine_status: "unknown",
      last_updated_time: row.last_updated_time,
    }));
    return Response.json(payload, { headers });
  } catch (error) {
    const code = /^[A-Z0-9]{5}$/.test(error?.code ?? "") ? error.code : "read_failed";
    console.error({ event: "hk_dashboard_read_failed", code });
    return Response.json({ error: "database_read_failed" }, { status: 502, headers });
  }
}
