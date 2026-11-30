const maxResponseBytes = 2 * 1024 * 1024;
const requestTimeoutMs = 10_000;

export class HubError extends Error {
  constructor(path, status, sessionRejected) {
    super("myqtthub_" + path.slice(1) + "_http_" + status);
    this.sessionRejected = sessionRejected;
  }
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
    const tokenRejected = response.status === 401 || (
      response.status === 400 &&
      /(?:expired|invalid|unknown|not found|not valid).{0,40}token|token.{0,40}(?:expired|invalid|unknown|not found|not valid)/i.test(text)
    );
    throw new HubError(path, response.status, Boolean(tokenId && tokenRejected));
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
  const request = { tokenId, limit: 150 };
  if (ackId > 0) request.ack = ackId;
  const result = await post(hub, "/pull", request, tokenId);
  if (!Array.isArray(result?.messages) ||
      ![result.pending, result.dropped, result.replacedDiscarded].every(
        value => Number.isSafeInteger(value) && value >= 0
      )) {
    throw new Error("myqtthub_invalid_pull_response");
  }
  return result;
}
