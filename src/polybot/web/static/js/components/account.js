import * as api from "../api.js";
import { address, h } from "../dom.js";
import { when } from "../format.js";
import { on } from "../state.js";

const CONNECTIONS = {
  session_key: ["Deposit Wallet + Session Key", "Recommended. Your Deposit Wallet keeps the money; this server holds only a session key that can place and cancel orders until it expires."],
  relayer_account: ["Relayer account", "Your Deposit Wallet trades through a Relayer API key that belongs to it."],
  builder_bot: ["Builder bot", "Builder API credentials provision a dedicated Deposit Wallet for this bot."],
  observe: ["Observe only", "No trading keys. The bot forecasts and simulates; it cannot trade or move money."],
};
const ADVANCED = {
  legacy_smart_wallet: ["Legacy smart wallet", "A Polymarket Proxy or Safe wallet, signed by the encrypted key file on this server."],
  allowlisted_eoa: ["Allowlisted EOA", "A plain wallet that signs its own orders. Only for an address verified as allowed to trade."],
};
const PILLS = [["can_buy", "BUY"], ["can_sell", "SELL"], ["can_merge", "MERGE"], ["can_redeem", "REDEEM"], ["can_withdraw", "WITHDRAW"], ["gas_sponsored", "GAS SPONSORED"]];
export const SIGNER_WARNING = "Fund the Deposit Wallet holder address only — NEVER send funds to the Session Signer address";
const BADGE = "CLOB-Only Session · Cannot Withdraw Funds";

const input = (id, value = "", props = {}) => h("input.mono", { id, value, maxlength: 100, autocomplete: "off", autocapitalize: "off", spellcheck: "false", ...props });
/** Saved keys are never sent back: the box stays empty and says whether one is saved. */
const keyInput = (id, saved) => input(id, "", { type: "password", autocomplete: "new-password", maxlength: 8192, placeholder: saved ? "Saved. Leave empty to keep it." : "" });
const field = (label, control) => h("div.field", {}, h("label", { for: control.id }, label), control);
const at = (iso) => (iso ? when(Date.parse(iso) / 1000) : "not stated");

/** Readiness, region, and the connection wizard. Only public addresses and "saved" flags reach the page. */
export function account(root) {
  const region = h("p.region", { role: "status" }), source = h("p.dim.hint");
  const pills = h("ul.pills", { "aria-label": "What this account can do" }), problems = h("ul.checks");
  const tabs = h("div.tabs", { role: "group", "aria-label": "Connection" }), older = h("div.tabs", { role: "group", "aria-label": "Older connections" });
  const panel = h("div.panel"), note = h("p.dim.hint", { role: "status" }), error = h("p.error", { role: "alert" });
  root.append(h("h2", {}, "Trading account"), region, pills, problems, source,
    h("h3", {}, "How the bot connects"), tabs, h("details.advanced", {}, h("summary", {}, "Advanced"), older), panel, note, error);

  let view, picked;
  for (const [group, list] of [[tabs, CONNECTIONS], [older, ADVANCED]]) {
    for (const [mode, [label]] of Object.entries(list)) {
      group.append(h("button.quiet", { type: "button", "data-mode": mode, onclick: () => { picked = mode; note.textContent = error.textContent = ""; drawPanel(); } }, label));
    }
  }

  function show(v) {
    view = v;
    const r = v.readiness;
    region.dataset.mode = v.region.mode;
    region.replaceChildren(h("b", {}, v.region.label), v.region.country ? ` · ${v.region.country}` : "");
    pills.replaceChildren(...PILLS.map(([key, label]) => h("li", { "data-ok": String(!!r[key]), "aria-label": `${label}: ${r[key] ? "yes" : "no"}` }, label)));
    problems.replaceChildren(...[...r.blocking_reasons, ...r.warnings].map((t) => h("li.warn", {}, t)));
    source.textContent = v.verified ? "Checked by the trading engine." : "From saved settings and recorded grants. The trading engine checks again when it runs.";
  }
  async function refresh() {
    try { show(await api.account()); } catch (err) { error.textContent = err.message; return; }
    if (!picked) { picked = view.connection_mode; drawPanel(); }
  }
  async function act(button, fn, done) {
    button.disabled = true;
    note.textContent = error.textContent = "";
    try {
      const v = await fn();
      show(v?.readiness ? v : await api.account());
      drawPanel();
      note.textContent = done;
    } catch (err) { error.textContent = err.message; button.disabled = false; }
  }
  const save = (button, changes, done) => act(button, () => api.saveSettings(Object.fromEntries(Object.entries(changes).filter(([, v]) => v !== undefined))), done);

  function signerStep() {
    const make = h("button.primary", { type: "button", onclick: () => act(make, api.sessionSigner, "Session signer ready. Only its public address leaves the server.") }, "Generate session signer");
    return [h("h3", {}, "Session signer"), view.session_signer_address
      ? [h("p", {}, h("span.badge", {}, BADGE)), address(view.session_signer_address), h("p.flag", {}, SIGNER_WARNING)]
      : [h("p.dim", {}, "A new key is created and kept encrypted on this server. Only its public address is shown."), h("div.actions", {}, make)]];
  }
  function grant() {
    const g = view.readiness.session_grant;
    if (!g) return h("p.dim", {}, "No grant recorded yet.");
    const verified = g.verified_at && g.registry_active;
    return h("ul.checks", {},
      h("li.ok", {}, `Scope: ${g.scopes.map((s) => s.toUpperCase()).join(", ") || "none"}`, g.withdraw_capable ? "" : h("span.dim", {}, "Cannot withdraw")),
      h(`li.${g.valid_until && Date.parse(g.valid_until) > Date.now() ? "ok" : "warn"}`, {}, `Valid until ${at(g.valid_until)}`),
      h(`li.${verified ? "ok" : "warn"}`, {}, verified ? `Verified ${at(g.verified_at)}` : "Not verified yet"));
  }
  function authorize() {
    const cred = input("acct-owner-key", "", { type: "password", maxlength: 16384, required: true });
    const pw = h("input", { id: "acct-pw", type: "password", autocomplete: "current-password", required: true });
    const verify = h("button.primary", { type: "submit" }, "Verify existing grant");
    const go = h("button.quiet", { type: "submit" }, "Grant CLOB trading for 4,315 hours");
    return h("details", {}, h("summary", {}, "Verify or grant access with a temporary owner key"),
      h("form", { onsubmit: (e) => {
        e.preventDefault();
        const body = [cred.value, e.submitter !== go, pw.value];
        cred.value = pw.value = ""; // the owner credential is used once and never kept, here or on the server
        go.disabled = verify.disabled = true;
        act(e.submitter ?? verify, () => api.authorizeSession(...body), "Session signer verified for CLOB trading.")
          .finally(() => { go.disabled = verify.disabled = false; });
      } }, h("p.dim.hint", {}, "Save the holder and owner first. The server uses this key once and never saves it. Verification only reads the owner registry. A new grant needs saved relayer or builder credentials and lasts just under 180 days."),
      field("Temporary owner private key", cred), field("Dashboard password", pw), h("div.actions", {}, verify, go)));
  }

  const PANELS = {
    session_key() {
      const holder = input("acct-holder", view.holder_address), owner = input("acct-owner", view.owner_address);
      const record = h("button.primary", { type: "submit" }, "Record and verify grant");
      return [signerStep(), h("h3", {}, "Deposit Wallet"),
        h("form", { onsubmit: (e) => {
          e.preventDefault();
          act(record, async () => {
            if (view.connection_mode !== "session_key") await api.saveSettings({ connection_mode: "session_key" });
            return api.verifyAccount({ holder_address: holder.value.trim(), owner_address: owner.value.trim() });
          }, "Grant recorded.");
        } }, field("Deposit Wallet holder address", holder), field("Owner address", owner),
        h("p.dim.hint", {}, "Grant the session signer CLOB trading for your Deposit Wallet on polymarket.com, then record it here."),
        h("div.actions", {}, record)), grant(), authorize()];
    },
    relayer_account() {
      const holder = input("acct-r-holder", view.holder_address), owner = input("acct-r-owner", view.relayer_api_key_address);
      const key = keyInput("acct-r-key", view.configured.relayer_api_key), go = h("button.primary", { type: "submit" }, "Save relayer account");
      const verify = h("button.quiet", { type: "button", disabled: view.connection_mode !== "relayer_account",
        onclick: () => act(verify, () => api.verifyAccount({ holder_address: holder.value.trim(), owner_address: owner.value.trim() }), "Deposit Wallet verified.") }, "Verify holder");
      return h("form", { onsubmit: (e) => {
        e.preventDefault();
        save(go, { connection_mode: "relayer_account", holder_address: holder.value.trim(), owner_address: owner.value.trim(), relayer_api_key: key.value.trim() || undefined, relayer_api_key_address: owner.value.trim() }, "Relayer account saved.");
        key.value = "";
      } }, field("Deposit Wallet holder address", holder), field("Relayer API key", key), field("Address that owns the key", owner), h("div.actions", {}, go, verify));
    },
    builder_bot() {
      const c = view.configured, code = input("acct-b-code", view.builder_code, { maxlength: 200 });
      const key = keyInput("acct-b-key", c.builder_api_key), secret = keyInput("acct-b-secret", c.builder_api_secret), pass = keyInput("acct-b-pass", c.builder_api_passphrase);
      const go = h("button.primary", { type: "submit" }, "Save builder credentials");
      const ready = view.connection_mode === "builder_bot" && c.builder_api_key && c.builder_api_secret && c.builder_api_passphrase;
      const make = h("button.quiet", { type: "button", disabled: !ready, onclick: () => act(make, api.provisionAccount, "Deposit Wallet provisioned.") }, "Provision a Deposit Wallet");
      return [h("form", { onsubmit: (e) => {
        e.preventDefault();
        save(go, { connection_mode: "builder_bot", builder_api_key: key.value.trim() || undefined, builder_api_secret: secret.value.trim() || undefined,
          builder_api_passphrase: pass.value.trim() || undefined, builder_code: code.value.trim() }, "Builder credentials saved.");
        key.value = secret.value = pass.value = "";
      } }, field("Builder API key", key), field("Builder API secret", secret), field("Builder API passphrase", pass), field("Builder code (optional)", code), h("div.actions", {}, go)),
      h("h3", {}, "Deposit Wallet"), view.holder_address ? address(view.holder_address) : h("p.dim", {}, "Not provisioned yet."), h("div.actions", {}, make)];
    },
  };
  const choose = (hint) => () => {
    const go = h("button.quiet", { type: "button", onclick: () => save(go, { connection_mode: picked }, "Connection saved.") }, "Use this connection");
    return [hint && h("p.dim.hint", {}, hint), view.connection_mode !== picked && h("div.actions", {}, go)];
  };
  PANELS.observe = choose("");
  PANELS.legacy_smart_wallet = choose("Create the wallet key below, then set the funding holder under System → Wallet.");
  PANELS.allowlisted_eoa = choose("Set the funding holder and the independently verified EOA under System → Wallet.");

  function drawPanel() {
    for (const b of [...tabs.children, ...older.children]) b.setAttribute("aria-pressed", String(b.dataset.mode === picked));
    const [label, about] = CONNECTIONS[picked] ?? ADVANCED[picked];
    panel.replaceChildren(...[h("p", {}, h("b", {}, view.connection_mode === picked ? `${label} is in use. ` : `${label}. `), about), PANELS[picked]()]
      .flat(Infinity).filter((k) => k != null && k !== false && k !== ""));
  }

  on("wallet", refresh); // grants, region and engine checks change with the wallet slice
}

/** Where to send money from other chains. The holder gets it; the signer never appears here. */
export function bridge() {
  const chain = h("select", { id: "bridge-chain" }), token = h("select", { id: "bridge-token" });
  const out = h("div"), error = h("p.error", { role: "alert" }), go = h("button.quiet", { type: "submit" }, "Show deposit address");
  let assets = [];
  const pick = () => token.replaceChildren(...assets.filter((a) => a.chain_id === chain.value)
    .map((a) => h("option", { value: a.token_address }, a.min_checkout_usd ? `${a.token_symbol} (at least $${a.min_checkout_usd})` : a.token_symbol)));
  chain.addEventListener("change", () => { pick(); out.replaceChildren(); });
  token.addEventListener("change", () => out.replaceChildren());
  api.bridgeAssets().then((r) => {
    assets = r.assets;
    chain.replaceChildren(...[...new Map(assets.map((a) => [a.chain_id, a.chain_name]))].map(([id, name]) => h("option", { value: id }, name)));
    pick();
  }, (err) => { error.textContent = err.message; });
  return [h("h3", {}, "Deposit from another chain"),
    h("form.bridge", { onsubmit: async (e) => {
      e.preventDefault();
      chain.disabled = token.disabled = go.disabled = true;
      error.textContent = "";
      out.replaceChildren();
      try {
        const d = await api.bridgeDeposit(chain.value, token.value);
        out.replaceChildren(h("p", {}, `Send ${token.selectedOptions[0]?.textContent ?? "it"} from ${chain.selectedOptions[0]?.textContent ?? "that chain"} to:`),
          ...Object.values(d.addresses).map((a) => (/^0x[0-9a-fA-F]{40}$/.test(a) ? address(a) : h("p.mono.tx", {}, a))), d.note ? h("p.dim", {}, d.note) : "");
      } catch (err) { error.textContent = err.message; out.replaceChildren(); }
      chain.disabled = token.disabled = go.disabled = false;
    } }, field("From chain", chain), field("Token", token), h("div.actions", {}, go)),
    out, error];
}
