import { Client } from "pg";
import { HubError, openSession, pull } from "./hub.js";
import { handleDashboardRequest } from "./dashboard.js";

const maxBatchesPerRun = 4;
const maxEncodedPayloadLength = 32_768;
const utf8 = new TextDecoder("utf-8", { fatal: true });
const requiredVariables = [
  "MQTT_HTTP_ORIGIN",
  "MQTT_CLIENT_ID",
  "MQTT_TOPIC",
  "MQTT_USERNAME",
  "MQTT_PASSWORD",
];
const safeErrorMessages = new Set([
  "worker_configuration_missing",
  "mqtt_http_origin_must_be_https_origin",
  "mqtt_pull_mode_invalid",
  "hyperdrive_binding_missing",
  "invalid_saved_ack_id",
  "myqtthub_invalid_json",
  "myqtthub_invalid_login_response",
  "myqtthub_invalid_pull_response",
  "myqtthub_response_too_large",
  "myqtthub_subscription_rejected",
  "myqtthub_unordered_message_ids",
]);

class MissingConfigurationError extends Error {
  constructor(missing) {
    super("worker_configuration_missing");
    this.missing = missing;
  }
}

export function failureCode(error) {
  if (error instanceof HubError || safeErrorMessages.has(error?.message)) return error.message;
  const faults = [error, error?.cause];
  const sqlState = faults.find(item => typeof item?.code === "string" && /^[A-Z0-9]{5}$/.test(item.code) &&
    /[0-9]/.test(item.code));
  if (sqlState) return "postgres_sqlstate_" + sqlState.code;

  const description = faults.map(item => String(item?.message ?? "")).join(" ");
  if (/illegal invocation/i.test(description)) return "invalid_runtime_invocation";
  if (/password authentication failed|sasl authentication|scram authentication/i.test(description)) {
    return "database_authentication_failed";
  }
  if (/hyperdrive/i.test(description)) return "hyperdrive_connection_failed";
  if (/ssl|tls|certificate/i.test(description)) return "tls_error";
  if (faults.some(item => item?.name === "AbortError" || item?.name === "TimeoutError") ||
      /timeout|timed out/i.test(description)) return "timeout";
  if (faults.some(item => ["ENOTFOUND", "ECONNREFUSED", "ECONNRESET", "EHOSTUNREACH", "ENETUNREACH"].includes(item?.code)) ||
      /network connection lost|connect\(\) failed|connection refused|fetch failed/i.test(description)) {
    return "network_connection_failed";
  }
  return "unexpected_error";
}

function configFrom(env) {
  const { MQTT_HTTP_ORIGIN, MQTT_CLIENT_ID, MQTT_TOPIC, MQTT_USERNAME, MQTT_PASSWORD } = env;
  const missing = requiredVariables.filter(name =>
    typeof env[name] !== "string" || env[name].trim().length === 0
  );
  if (missing.length > 0) throw new MissingConfigurationError(missing);
  const origin = new URL(MQTT_HTTP_ORIGIN);
  if (origin.protocol !== "https:" || origin.username || origin.password ||
      origin.pathname !== "/" || origin.search || origin.hash) {
    throw new Error("mqtt_http_origin_must_be_https_origin");
  }
  if (!env.HYPERDRIVE?.connectionString) throw new Error("hyperdrive_binding_missing");
  const pullMode = env.MQTT_PULL_MODE ?? "classic";
  if (pullMode !== "classic" && pullMode !== "ack") throw new Error("mqtt_pull_mode_invalid");
  return {
    origin: origin.origin,
    subscriberId: MQTT_CLIENT_ID,
    topic: MQTT_TOPIC,
    userName: MQTT_USERNAME,
    password: MQTT_PASSWORD,
    pullMode,
    fetch: (url, options) => globalThis.fetch(url, options),
  };
}

function textField(value) {
  return typeof value === "string" && value.length > 0 && value.length <= 256 &&
    !value.includes("\u0000") ? value : null;
}

function decodeMessage(message, topic) {
  if (message?.topic !== topic || typeof message.payload !== "string" ||
      message.payload.length > maxEncodedPayloadLength) return null;
  try {
    const bytes = Uint8Array.from(atob(message.payload), character => character.charCodeAt(0));
    const payload = JSON.parse(utf8.decode(bytes));
    if (!payload || typeof payload !== "object" || Array.isArray(payload)) return null;
    const clientId = textField(payload.client_id);
    const boardId = textField(payload.board_id);
    if (!clientId || !boardId) return null;
    if (payload.type === "mqtt_test") {
      const testId = textField(payload.test_id);
      return testId ? { client_id: clientId, board_id: boardId, test_id: testId } : null;
    }
    if (!["ok", "no_response", "partial", "stopped"].includes(payload.read_status)) return null;
    return {
      client_id: clientId,
      board_id: boardId,
      machine: textField(payload.machine) ?? clientId,
      payload,
    };
  } catch {
    return null;
  }
}

async function commitMessages(db, hub, result, acknowledgedId) {
  const latest = new Map();
  const tests = [];
  let rejected = 0;
  let previousId = 0;
  let nextAck = result.mode === "ack" ? acknowledgedId : 0;
  for (const message of result.messages) {
    if (result.mode === "ack") {
      if (!Number.isSafeInteger(message?.id) || message.id <= previousId) {
        throw new Error("myqtthub_unordered_message_ids");
      }
      previousId = message.id;
      if (message.id <= acknowledgedId) continue;
      nextAck = message.id;
    }
    const reading = decodeMessage(message, hub.topic);
    if (!reading) rejected++;
    else if ("test_id" in reading) tests.push(reading);
    else latest.set(reading.client_id, reading);
  }

  if (latest.size > 0) {
    await db.query(`
      INSERT INTO hk_mqtt.latest (client_id, board_id, machine, payload)
      SELECT client_id, board_id, machine, payload
      FROM jsonb_to_recordset($1::jsonb)
        AS readings(client_id text, board_id text, machine text, payload jsonb)
      ON CONFLICT (client_id) DO UPDATE
      SET board_id = EXCLUDED.board_id, machine = EXCLUDED.machine,
          ingested_at = EXCLUDED.ingested_at, payload = EXCLUDED.payload`,
    [JSON.stringify([...latest.values()])]);
  }
  if (tests.length > 0) {
    await db.query(`
      INSERT INTO hk_mqtt.test_receipts (client_id, test_id, board_id)
      SELECT client_id, test_id, board_id
      FROM jsonb_to_recordset($1::jsonb)
        AS tests(client_id text, test_id text, board_id text)
      ON CONFLICT (client_id, test_id) DO NOTHING`,
    [JSON.stringify(tests)]);
  }
  return { nextAck, updatedBoards: latest.size, tests: tests.length, rejected };
}

async function processBatch(db, hub, key, progress) {
  progress.stage = "postgres_lock_state";
  await db.query("BEGIN");
  try {
    const { rows: [state] } = await db.query(`
      SELECT token_id, token_expires_at, ack_id
      FROM hk_mqtt.consumer_state
      WHERE broker_origin = $1 AND subscriber_id = $2 AND topic = $3
      FOR UPDATE SKIP LOCKED`, key);

    if (!state) {
      await db.query("COMMIT");
      return { event: "hk_mqtt_already_running", more: false };
    }

    if (!state.token_id || new Date(state.token_expires_at).getTime() <= Date.now() + 15_000) {
      progress.stage = "myqtthub_open_session";
      const session = await openSession(hub);
      progress.stage = "postgres_save_session";
      await db.query(`
        UPDATE hk_mqtt.consumer_state
        SET token_id = $4, token_expires_at = $5, ack_id = 0
        WHERE broker_origin = $1 AND subscriber_id = $2 AND topic = $3`,
      [...key, session.tokenId, session.expiresAt]);
      await db.query("COMMIT");
      return { event: "hk_mqtt_session_saved", more: true };
    }

    const ackId = Number(state.ack_id);
    if (!Number.isSafeInteger(ackId) || ackId < 0) throw new Error("invalid_saved_ack_id");
    progress.stage = "myqtthub_pull";
    const result = await pull(hub, state.token_id, ackId);
    progress.stage = "postgres_write_messages";
    const written = await commitMessages(db, hub, result, ackId);
    if (written.nextAck !== ackId) {
      await db.query(`
        UPDATE hk_mqtt.consumer_state SET ack_id = $4
        WHERE broker_origin = $1 AND subscriber_id = $2 AND topic = $3`,
      [...key, written.nextAck]);
    }
    // The next pull acknowledges the saved cursor after these writes commit.
    progress.stage = "postgres_commit";
    await db.query("COMMIT");
    return {
      event: "hk_mqtt_batch_committed",
      pull_mode: result.mode,
      more: result.pending > 0,
      pending: result.pending,
      dropped: result.dropped,
      replacedDiscarded: result.replacedDiscarded,
      updatedBoards: written.updatedBoards,
      tests: written.tests,
      rejected: written.rejected,
    };
  } catch (error) {
    if (error instanceof HubError && error.sessionRejected) {
      progress.stage = "postgres_clear_rejected_session";
      await db.query(`
        UPDATE hk_mqtt.consumer_state
        SET token_id = NULL, token_expires_at = NULL, ack_id = 0
        WHERE broker_origin = $1 AND subscriber_id = $2 AND topic = $3`, key);
      await db.query("COMMIT");
      return { event: "hk_mqtt_session_rejected", more: false };
    }
    try {
      await db.query("ROLLBACK");
    } catch (rollbackError) {
      console.warn({ event: "hk_mqtt_rollback_failed", code: failureCode(rollbackError) });
    }
    throw error;
  }
}

export async function ingest(db, hub, progress = {}) {
  progress.stage = "postgres_prepare_state";
  const key = [hub.origin, hub.subscriberId, hub.topic];
  await db.query(`
    INSERT INTO hk_mqtt.consumer_state (broker_origin, subscriber_id, topic)
    VALUES ($1, $2, $3) ON CONFLICT DO NOTHING`, key);
  for (let i = 0; i < maxBatchesPerRun; i++) {
    const result = await processBatch(db, hub, key, progress);
    const writeLog = result.dropped || result.replacedDiscarded || result.rejected ||
      result.event === "hk_mqtt_session_rejected" ? console.warn : console.log;
    writeLog(result);
    if (!result.more) break;
  }
}

export default {
  fetch(request, env) {
    return handleDashboardRequest(request, env);
  },
  async scheduled(_event, env) {
    let db;
    const progress = { stage: "configuration" };
    try {
      const hub = configFrom(env);
      progress.stage = "postgres_connect";
      db = new Client({
        connectionString: env.HYPERDRIVE.connectionString,
        connectionTimeoutMillis: 10_000,
        query_timeout: 20_000,
      });
      await db.connect();
      await ingest(db, hub, progress);
    } catch (error) {
      const code = failureCode(error);
      const details = { event: "hk_mqtt_failed", stage: progress.stage, code };
      if (error instanceof MissingConfigurationError) details.missing = error.missing;
      console.error(details);
      throw new Error(progress.stage + ": " + code);
    } finally {
      if (db) {
        try {
          await db.end();
        } catch (error) {
          console.warn({ event: "hk_mqtt_database_close_failed", code: failureCode(error) });
        }
      }
    }
  },
};
