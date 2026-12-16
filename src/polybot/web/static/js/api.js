let csrf = "";
let onSignedOut = () => {};
export const whenSignedOut = (fn) => (onSignedOut = fn);

const enc = encodeURIComponent;
const qs = (q) => new URLSearchParams(Object.entries(q).filter(([, v]) => v != null && v !== "")).toString();
/** FastAPI sends a string for our errors and a list for validation errors. */
const reason = (d) => (typeof d === "string" ? d : Array.isArray(d) ? d.map((e) => e.msg).join("; ") : null);

async function call(method, path, body, timeout = 30_000) {
  let res;
  try {
    res = await fetch(`/api${path}`, {
      method,
      credentials: "same-origin",
      headers: { "X-CSRF-Token": csrf, ...(body && { "Content-Type": "application/json" }) },
      body: body && JSON.stringify(body),
      signal: AbortSignal.timeout(timeout),
    });
  } catch {
    throw new Error("The bot did not answer. Check your connection, then look at the page before trying again.");
  }
  const data = await res.json().catch(() => ({}));
  if (res.status === 401 && path !== "/auth/login") onSignedOut();
  if (!res.ok) throw Object.assign(new Error(reason(data.detail) ?? `The bot refused that (${res.status}).`), { status: res.status });
  if (data.csrf_token) csrf = data.csrf_token;
  return data;
}

export const me = () => call("GET", "/auth/me");
export const session = () => call("GET", "/auth/session");
export const login = (username, password) => call("POST", "/auth/login", { username, password });
export const logout = () => call("POST", "/auth/logout").then(() => onSignedOut());
export const control = (verb, body) => call("POST", `/control/${verb}`, body);
export const equity = (range) => call("GET", `/equity?${qs({ range })}`);
export const closeQuote = (id) => call("GET", `/positions/${enc(id)}/close-quote`);
export const closePosition = (id, min_price, block_reentry) => call("POST", `/positions/${enc(id)}/close`, { min_price, block_reentry });
export const mergePair = (id) => call("POST", `/positions/${enc(id)}/merge`);
export const cancelOrder = (id) => call("DELETE", `/orders/${enc(id)}`);
export const decisions = (q) => call("GET", `/decisions?${qs(q)}`);
export const decision = (id) => call("GET", `/decisions/${enc(id)}`);
export const resolveAction = (id, action) => call("POST", `/actions/${enc(id)}/resolve`, { action });
export const prepareWithdrawal = (draft) => call("POST", "/withdrawals", draft);
export const confirmWithdrawal = (id, password) => call("POST", `/withdrawals/${enc(id)}/confirm`, { password });
export const rejectWithdrawal = (id) => call("POST", `/withdrawals/${enc(id)}/reject`);
export const transactions = () => call("GET", "/wallet/transactions");
export const settings = () => call("GET", "/settings");
export const saveSettings = (changes, password) => call("PUT", "/settings", { changes, password });
export const switchMode = (mode, password) => call("POST", "/mode", { mode, password });
export const testConnection = (name) => call("POST", "/health/test", { name });
export const log = (q) => call("GET", `/log?${qs(q)}`);
export const oauthStatus = () => call("GET", "/oauth/status");
export const oauth = (provider, action, body) => call("POST", `/oauth/${enc(provider)}/${enc(action)}`, body);
export const testAI = (slot) => call("POST", "/ai/test", { slot }, 610_000);
export const initWallet = () => call("POST", "/wallet/init");
export const account = () => call("GET", "/account");
export const sessionSigner = () => call("POST", "/account/session-signer");
export const verifyAccount = (body) => call("POST", "/account/verify", body);
export const authorizeSession = (owner_credential, verify_only, password) => call("POST", "/account/authorize-session", { owner_credential, verify_only, password }, 120_000);
export const provisionAccount = () => call("POST", "/account/provision", undefined, 120_000);
export const bridgeAssets = () => call("GET", "/account/bridge/assets");
export const bridgeDeposit = (chain_id, token_address) => call("POST", "/account/bridge/deposit", { chain_id, token_address });
export const promotion = () => call("GET", "/promotion/status");
export const armCanary = (password) => call("POST", "/promotion/arm-canary", { password });
