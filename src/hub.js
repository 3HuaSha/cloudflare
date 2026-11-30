const maxResponseBytes = 2 * 1024 * 1024;
const requestTimeoutMs = 10_000;
const brokerFieldNames = [
  "clientId", "userName", "password", "cleanSession", "tokenId", "subscriptions", "ack", "limit",
];

export class HubError extends Error {
  constructor(path, status, sessionRejected, reason) {
    const suffix = reason ? "_" + reason : "";
    super("myqtthub_" + path.slice(1) + "_http_" + status + suffix);
    this.sessionRejected = sessionRejected;
  }
}

function brokerRejection(status, text) {
  const fields = brokerFieldNames.filter(field =>
    text.includes('"obj.' + field + '"') || text.includes('"/' + field + '"')
  );
  if (/no cookie configured|(?:missing|required).{0,35}tokenId cookie|tokenId cookie.{0,35}(?:missing|required)/i.test(text)) {
    return { reason: "token_cookie_missing", fields };
  }
  if (status === 401 || /\blogin session (?:is )?(?:needed|required|not found|expired)\b|\b(?:expired|invalid|unknown) token(?:Id)?\b|\btoken(?:Id)? (?:is )?(?:expired|invalid|unknown|not found|not valid)\b/i.test(text)) {
    return { reason: "session_invalid", fields };
  }
  if (fields.length || /json parse failure|error\.path\.missing|json validation/i.test(text)) {
    return { reason: "request_validation_failed", fields };
  }
  if (status === 429) return { reason: "rate_limited", fields };
  if (/\back\b|acknowledg/i.test(text)) return { reason: "ack_rejected", fields };
  if (/\blimit\b|out of range/i.test(text)) return { reason: "limit_rejected", fields };
  if (status === 403 || /permission|not authorized|forbidden|access denied|service denied/i.test(text)) {
    return { reason: "permission_denied", fields };
  }
  if (/not supported|not implemented|unknown service/i.test(text)) {
    return { reason: "operation_unsupported", fields };
  }
  return { reason: "unclassified", fields };
}

async function bodyText(response) {
  if (!response.body) return "";
  const reader = response.body.getReader();
  const decoder = new TextDecoder();
  let size = 0;
  let text = "";
  try {
    for (;;) {
      const { value, done } = await reader.read();
      if (done) return text + decoder.decode();
      size += value.byteLength;
      if (size > maxResponseBytes) {
        await reader.cancel();
        throw new Error("myqtthub_response_too_large");
      }
      text += decoder.decode(value, { stream: true });
    }
  } finally {
    reader.releaseLock();
  }
}

async function post(hub, path, body, tokenId) {
  const headers = { "Content-Type": "application/json", Accept: "application/json" };
  if (tokenId) headers.Cookie = "tokenId=" + tokenId;
  const response = await hub.fetch(new URL(path, hub.origin), {
    method: "POST",
    headers,
    body: JSON.stringify(body),
    redirect: "manual",
    signal: AbortSignal.timeout(requestTimeoutMs),
  });
  const text = await bodyText(response);
  if (!response.ok) {
    const { reason, fields } = brokerRejection(response.status, text);
    const details = {
      event: "hk_mqtt_broker_rejected",
      endpoint: path,
      status: response.status,
      reason,
    };
    if (fields.length) details.fields = fields;
    if (path === "/pull") {
      details.ack_sent = Object.hasOwn(body, "ack");
      details.limit_sent = Object.hasOwn(body, "limit");
    }
    console.warn(details);
    const tokenRejected = tokenId && reason === "session_invalid" &&
      (response.status === 400 || response.status === 401);
    throw new HubError(path, response.status, Boolean(tokenRejected),
      reason === "unclassified" ? undefined : reason);
  }
  try {
    return JSON.parse(text);
  } catch {
    throw new Error("myqtthub_invalid_json");
  }
}

export async function openSession(hub) {
  const login = await post(hub, "/login", {
    clientId: hub.subscriberId,
    userName: hub.userName,
    password: hub.password,
    cleanSession: false,
  });
  if (typeof login?.tokenId !== "string" ||
      !/^[A-Za-z0-9._~-]{1,256}$/.test(login.tokenId) ||
      !Number.isSafeInteger(login.validUntil) ||
      login.validUntil * 1000 <= Date.now() + 15_000) {
    throw new Error("myqtthub_invalid_login_response");
  }
  const code = await post(hub, "/subscribe", {
    tokenId: login.tokenId,
    subscriptions: [[hub.topic, 1]],
  }, login.tokenId);
  if (!Array.isArray(code) || code.length !== 1 || ![0, 1].includes(code[0])) {
    throw new Error("myqtthub_subscription_rejected");
  }
  return { tokenId: login.tokenId, expiresAt: new Date(login.validUntil * 1000) };
}

export async function pull(hub, tokenId, ackId) {
  const classic = hub.pullMode === "classic";
  const request = { tokenId };
  if (!classic) {
    request.limit = 150;
    if (ackId > 0) request.ack = ackId;
  }
  const result = await post(hub, "/pull", request, tokenId);
  if (Array.isArray(result)) {
    return {
      mode: "classic",
      messages: result,
      pending: null,
      dropped: null,
      replacedDiscarded: null,
    };
  }
  if (Array.isArray(result?.messages)) {
    const count = value => {
      const number = typeof value === "string" && /^\d+$/.test(value) ? Number(value) : value;
      return Number.isSafeInteger(number) && number >= 0 ? number : null;
    };
    return {
      mode: classic ? "classic" : "ack",
      messages: result.messages,
      pending: classic ? null : count(result.pending),
      dropped: count(result.dropped),
      replacedDiscarded: count(result.replacedDiscarded),
    };
  }
  console.warn({
    event: "hk_mqtt_unexpected_pull_shape",
    body_type: result === null ? "null" : typeof result,
    has_messages_field: Boolean(result && typeof result === "object" && Object.hasOwn(result, "messages")),
    messages_type: typeof result?.messages,
  });
  throw new Error("myqtthub_invalid_pull_response");
}
