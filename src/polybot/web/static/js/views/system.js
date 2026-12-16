import * as api from "../api.js";
import { now } from "../clock.js";
import { band, real } from "../components/header.js";
import { providers } from "../components/providers.js";
import { closeSheet, h, sheet, stamp, sync } from "../dom.js";
import { gain, money, qty, span, words } from "../format.js";
import { on, state } from "../state.js";
import { meter } from "./desk.js";

const WORD = { ok: "Working", warn: "Degraded", fail: "Failing", off: "Off", unknown: "Not checked" };
const LEVELS = { "": "All", info: "Info and worse", warning: "Warnings and errors", error: "Errors only" };
const MODES = {
  paper: ["Paper", "Switch to paper…", "Simulated money at live prices. Nothing is sent to the exchange."],
  shadow: ["Shadow", "Switch to shadow…", "Live prices and recorded decisions; no orders are sent. Shadow results feed the promotion gate."],
  canary: ["$100 Canary", "Arm $100 canary…", "Real money inside the canary caps."],
  live: ["Live", "Switch to live…", "Trading with real money."],
};
const RISK = { paper: 0, shadow: 0, canary: 1, live: 2 };
/** Settings in the order and words the page shows them. Fractions stay fractions: 0.06 is 6%. */
const LABELS = {
  paper_starting_balance_usd: ["Starting paper balance", "USD, before the first order or withdrawal"],
  max_position_usd: ["Most per outcome position", "USD, 0 disables this cap"],
  max_daily_loss_pct: ["Daily loss as a fraction of equity", "0 disables this cap. The lower loss limit applies."],
  max_trade_usd: ["Most per trade", "USD"],
  max_market_exposure_usd: ["Most in one market", "USD"],
  max_event_exposure_usd: ["Most in one event", "USD"],
  max_category_exposure_pct: ["Most in one category", "fraction of equity, 0.35 = 35%"],
  max_total_exposure_pct: ["Most in the market overall", "fraction of equity"],
  max_daily_loss_usd: ["Stop for the day after losing", "USD, resets at midnight UTC"],
  min_edge: ["Smallest edge after costs to trade", "fraction, 0.06 = 6 pts"],
  min_confidence: ["Smallest AI confidence to trade", "fraction"],
  kelly_fraction: ["Kelly fraction", "0.25 = a quarter of full Kelly"],
  take_profit_pct: ["Take profit at a gain of", "fraction of the entry price"],
  stop_loss_pct: ["Stop loss at a loss of", "fraction of the entry price"],
  min_market_liquidity_usd: ["Skip markets with liquidity below", "USD"],
  min_market_volume_24h_usd: ["Skip markets that traded less than this in a day", "USD"],
  max_spread: ["Skip markets with a spread over", "price, 0.06 = 6¢"],
  min_hours_to_resolution: ["Skip markets ending within", "hours"],
  max_days_to_resolution: ["Skip markets ending after", "days"],
  annual_capital_hurdle_rate: ["Yearly return the edge must beat", "fraction, 0.20 = 20% a year"],
  prefer_maker_post_only: ["Prefer resting orders that pay no taker fee", ""],
  resting_order_ttl_seconds: ["Cancel resting orders after", "seconds"],
  max_markets_per_scan: ["Markets the AI looks at per scan", "count"],
  llm_timeout_seconds: ["AI request timeout", "seconds"],
  llm_prior_shrinkage: ["Pull the AI's estimate toward the market by", "fraction"],
  max_llm_calls_per_day: ["AI calls per day", "count"],
  max_daily_llm_budget_usd: ["AI budget per day", "USD"],
  llm_price_move_trigger: ["Ask the AI again after a price move of", "price, 0.05 = 5¢"],
  enable_live_arb: ["Trade YES + NO pairs that cost less than $1", ""],
  min_net_arb_edge_per_share: ["Smallest pair profit per share", "USD"],
  profit_prompt_threshold_usd: ["Offer a payout when profit passes", "USD"],
  max_book_age_ms: ["Oldest order book to accept", "milliseconds"],
  max_pair_skew_ms: ["Largest time difference between pair quotes", "milliseconds"],
  max_unhedged_ms: ["Longest unhedged interval", "milliseconds"],
  max_unwind_loss_usd: ["Most to lose unwinding a pair", "USD"],
  max_tx_gas_pol: ["Maximum gas per transaction", "POL"],
  max_fee_per_gas_gwei: ["Maximum fee per gas", "Gwei"],
  max_priority_fee_gwei: ["Maximum priority fee", "Gwei"],
  cancel_open_orders_on_shutdown: ["Cancel open orders on shutdown", ""],
  min_pol_gas: ["Warn when POL falls below", "POL"],
  auto_wrap_collateral: ["Wrap USDC.e into pUSD automatically", ""],
  auto_redeem_positions: ["Redeem resolved positions automatically", ""],
  scan_interval_seconds: ["Scan for markets every", "seconds"],
  guardian_interval_seconds: ["Check exits every", "seconds"],
  wallet_sync_interval_seconds: ["Sync the wallet every", "seconds"],
};

function confirmLive(title, error, run) {
  if (!real(state.engine?.mode)) {
    run("").catch((err) => { error.textContent = err.message; });
    return;
  }
  const pw = h("input", { type: "password", id: "change-pw", autocomplete: "current-password", required: true });
  const problem = h("p.error", { role: "alert" }), save = h("button.primary", { type: "submit" }, "Confirm");
  sheet(h("form", { onsubmit: async (event) => {
    event.preventDefault();
    save.disabled = true;
    try { await run(pw.value); closeSheet(); }
    catch (err) { problem.textContent = err.message; save.disabled = false; }
    finally { pw.value = ""; }
  } }, band(), h("h2", {}, title), h("label", { for: pw.id }, "Web panel password"), pw, problem,
    h("div.actions", {}, save, h("button.quiet", { type: "button", onclick: closeSheet }, "Cancel"))));
}

function connections(root, settings, title, fields) {
  const error = h("p.error", { role: "alert" }), saved = h("p.dim.hint", { role: "status" });
  const form = h("form.config"), save = h("button.primary", { type: "submit" }, `Save ${title.toLowerCase()}`);
  const read = {};
  function draw(s) {
    form.replaceChildren();
    for (const [name, label] of Object.entries(fields)) {
      const value = s.mutable[name], secret = s.secrets[name], id = `set-${name}`;
      if (typeof value === "boolean") {
        const control = h("input", { type: "checkbox", id, checked: value });
        form.append(h("label.check", {}, control, label));
        read[name] = () => control.checked === value ? undefined : control.checked;
      } else {
        const control = h("input", { id, type: secret ? "password" : "text", value: value ?? "", maxlength: 8192, inputmode: typeof value === "number" ? "decimal" : null,
          placeholder: secret?.masked, spellcheck: "false", autocomplete: secret ? "new-password" : "off" });
        form.append(h("div.field", {}, h("label", { for: id }, label), control));
        const clear = h("input", { type: "checkbox", onchange: () => {
          control.disabled = clear.checked;
          if (clear.checked) control.value = "";
        } });
        if (secret?.configured) form.append(h("label.check", {}, clear, `Clear saved ${label}`));
        read[name] = () => {
          const v = control.value.trim();
          return clear.checked ? "" : secret ? v || undefined : v === String(value ?? "") ? undefined : typeof value === "number" ? Number(v) : v;
        };
      }
    }
    form.append(h("div.actions", {}, save), saved, error);
  }
  form.addEventListener("submit", (event) => {
    event.preventDefault();
    const changes = {};
    error.textContent = saved.textContent = "";
    for (const [name, fn] of Object.entries(read)) {
      const value = fn();
      if (value !== undefined) changes[name] = value;
    }
    if (!Object.keys(changes).length) { saved.textContent = "Nothing changed."; return; }
    confirmLive(`Update ${title.toLowerCase()}?`, error, async (password) => {
      save.disabled = true;
      try {
        const result = await api.saveSettings(changes, password);
        draw(result.settings);
        saved.textContent = "Settings saved.";
      } finally { save.disabled = false; }
    });
  });
  draw(settings);
  root.append(h("h2", {}, title), form);
}

export function system(root) {
  const checks = h("div.rows"), ai = h("div.meters"), aiNote = h("p.dim");
  const mode = h("div"), golive = h("ul.checks"), record = h("p");
  const gateFigures = h("tbody"), gateNav = h("div.meters"), navNote = h("p.dim"), gateChecks = h("ul.checks"), gateNote = h("p.dim"), gateError = h("p.error", { role: "alert" });
  const arm = h("button.primary", { type: "button", onclick: () => switchTo("canary") }, MODES.canary[1]);
  const recheck = h("button.quiet", { type: "button", onclick: () => loadGate() }, "Check again");
  let gate; // the last promotion status; read by the mode buttons too
  const form = h("form.settings"), formError = h("p.error", { role: "alert" }), saved = h("p.dim", { role: "status" }), readonly = h("dl.readonly");
  const log = h("ol.log"), logError = h("p.error", { role: "alert" }), user = h("p"), outError = h("p.error", { role: "alert" });
  const levels = h("select", { id: "log-level" }, Object.entries(LEVELS).map(([v, t]) => h("option", { value: v }, t)));
  const older = h("button.quiet", { type: "button" }, "Show older");
  const theme = h("select", { id: "theme" }, h("option", { value: "" }, "Same as this device"), h("option", { value: "light" }, "Light"), h("option", { value: "dark" }, "Dark"));
  const providersRoot = h("div.providers"), research = h("section"), notifications = h("section"), wallet = h("section");
  root.append(
    h("section.full", {}, h("h2", {}, "AI Providers"), providersRoot),
    h("div.full.config-grid", {}, research, notifications, wallet),
    h("section.wide", {}, h("h2", {}, "Connections"), checks),
    h("section", {}, h("h2", {}, "AI usage today"), ai, aiNote),
    h("section", {}, h("h2", {}, "Trading mode"), mode, h("h3", {}, "Before trading real money"), golive, h("h3", {}, "Paper record"), record),
    h("section.wide.gate", {}, h("h2", {}, "Promotion gate: shadow to canary"), gateNote, h("table", {}, gateFigures),
      h("h3", {}, "Today’s NAV, UTC and flow-adjusted"), navNote, gateNav, h("h3", {}, "What still blocks promotion"), gateChecks,
      h("div.actions", {}, arm, recheck), gateError),
    h("section.wide", {}, h("h2", {}, "Risk Guardrails & Strategy"), form, formError, saved, h("h3", {}, "Deployment"), readonly),
    h("section", {}, h("h2", {}, "Event log"), h("label", { for: "log-level" }, "Show"), levels, logError, log, h("div.actions", {}, older)),
    h("section", {}, h("h2", {}, "This browser"), h("label", { for: "theme" }, "Colours"), theme, user,
      h("div.actions", {}, h("button.quiet", { type: "button", onclick: () => api.logout().catch((err) => { outError.textContent = err.message; }) }, "Sign out")), outError));

  // Built once and updated in place: the engine slice arrives every 15 s and must not steal focus.
  const modeText = h("p"), envNote = h("p.flag");
  const to = Object.fromEntries(Object.entries(MODES).map(([m, [, label]]) => [m, h("button.quiet", { type: "button", onclick: () => switchTo(m) }, label)]));
  const notReady = h("p.dim", {}, "Canary and live need the promotion gate and every item below to pass first.");
  mode.append(modeText, envNote, h("div.actions", {}, Object.values(to)), notReady);
  on("health", (hl) => {
    sync(checks, hl.checks, (c) => c.id, check);
    const a = hl.ai;
    sync(ai, [
      { name: "Calls", used: a.calls, cap: a.max_calls, fmt: (n) => qty(n, 0) },
      { name: "Spend", used: a.spend, cap: a.budget, fmt: money },
    ], (r) => r.name, meter);
    aiNote.textContent = `${qty(a.tokens_in, 0)} tokens in, ${qty(a.tokens_out, 0)} out. New calls stop at either limit until midnight UTC.`;
    golive.replaceChildren(...hl.golive.map((c) => h(`li.${c.ok ? "ok" : "warn"}`, {}, c.label, c.detail && h("span.dim", {}, c.detail))));
    const r = hl.record;
    record.textContent = `${r.closed} closed paper trade${r.closed === 1 ? "" : "s"}${r.closed ? `, ${r.wins} made money` : ""}. `
      + (r.scored ? `Over ${r.scored} resolved forecasts the AI scored ${r.ai_brier.toFixed(3)} and the market ${r.market_brier.toFixed(3)} (Brier score; lower is closer to the results).`
        : "No forecasts have resolved yet, so the AI can't be compared with the market.");
    drawMode();
  });
  on("engine", drawMode);
  function drawMode() {
    const e = state.engine, hl = state.health;
    if (!e || !hl) return;
    const [name, , about] = MODES[e.mode] ?? MODES.paper, ready = !!gate?.can_arm;
    modeText.replaceChildren(h("b", {}, `${name}. `), about);
    // A restart never raises the risk above TRADING_MODE in .env (startup_mode on the server).
    envNote.hidden = !(RISK[e.mode] > RISK[e.env_mode]);
    envNote.textContent = `TRADING_MODE in .env is ${e.env_mode}, so a restart returns to paper.`;
    for (const [m, b] of Object.entries(to)) {
      b.hidden = m === e.mode;
      b.disabled = m === "live" ? !gate?.can_go_live : m === "canary" && !ready;
    }
    notReady.hidden = real(e.mode) || ready;
  }

  // The gate reads the whole shadow record, so it is checked when this page opens, not on every update.
  const figure = (label, value, ok) => h("tr", {}, h("th", { scope: "row" }, label, ok === false ? [" ", h("span.failed", {}, "Not met")] : ""), h("td.num", {}, value));
  async function loadGate() {
    recheck.disabled = true;
    try {
      gate = await api.promotion();
      gateError.textContent = "";
      drawGate();
      drawMode();
    } catch (err) { gateError.textContent = err.message; }
    recheck.disabled = false;
  }
  function drawGate() {
    const r = gate.report, n = gate.nav;
    gateNote.textContent = gate.enforced ? `Canary needs ${gate.targets.days} shadow days, ${gate.targets.clusters} resolved clusters, a Brier upper bound below 0, a profit after fees and no toxic fills.`
      : "The gate is reported but not enforced (ENFORCE_SHADOW_PROMOTION_GATE is off).";
    gateFigures.replaceChildren(
      figure("ΔBS, paired Brier: AI minus market", qty(r.paired_brier_delta, 4)),
      figure("ΔBS, 95% upper bound", qty(r.paired_brier_upper_95, 4), r.paired_brier_upper_95 != null && r.paired_brier_upper_95 < 0),
      figure("Brier skill score", qty(r.brier_skill_score, 3)),
      figure("Resolved clusters", `${r.resolved_clusters} of ${gate.targets.clusters}`, r.resolved_clusters >= gate.targets.clusters),
      figure("Shadow days", `${r.cohort_days} of ${gate.targets.days}`, r.cohort_days >= gate.targets.days),
      figure("Shadow net profit after fees", gain(r.shadow_net_pnl_usd), r.shadow_net_pnl_usd > 0),
      figure("60 s markout", r.avg_markout_60s_bps == null ? "—" : `${qty(r.avg_markout_60s_bps, 1)} bps`));
    navNote.textContent = `${gain(n.daily_pnl)} today on ${money(n.nav)} in ${gate.mode}${n.checkpointed ? "" : ", from the start of the record"}. Limits are the canary caps.`;
    sync(gateNav, [
      { name: "Lost today", used: Math.max(0, -n.daily_pnl), cap: n.loss_cap },
      { name: "Peak drawdown", used: n.drawdown, cap: n.drawdown_cap },
    ], (m) => m.name, meter);
    const reasons = {
      insufficient_resolved_clusters: "More independent events must resolve.",
      insufficient_shadow_days: "Run Shadow on more days.",
      paired_brier_not_significant: "The model has yet to beat the market with 95% confidence.",
      shadow_net_pnl_non_positive: "Shadow needs a profit after trading and model costs.",
      account_cannot_buy: "The account cannot open trades.",
      account_cannot_sell: "The account cannot close trades.",
      adverse_60s_markout: "Fills show excessive adverse price movement after 60 seconds.",
    };
    const blocked = [...r.blocking_reasons.map((s) => reasons[s.split(":")[0]] ?? words(s)),
      ...gate.golive.filter((c) => !c.ok).map((c) => c.label)];
    gateChecks.replaceChildren(...(blocked.length ? blocked.map((t) => h("li.warn", {}, t)) : [h("li.ok", {}, "Nothing. The canary can be armed.")]));
    if (gate.can_arm && !gate.can_go_live) gateChecks.append(h("li.warn", {}, "Live needs a completed, profitable Canary record."));
    arm.hidden = real(gate.mode);
    arm.disabled = !gate.can_arm;
  }
  const enterGate = () => { if (location.hash === "#/system") loadGate(); };
  addEventListener("hashchange", enterGate);
  enterGate();

  // Settings: read once, edited in place, and a diff to approve before anything is saved.
  let current = {};
  const load = () => api.settings().then((s) => {
    draw(s);
    providers(providersRoot, s, confirmLive);
    const ensemble = h("section.provider");
    providersRoot.insertBefore(ensemble, providersRoot.lastChild); // before the shared error line
    connections(ensemble, s, "Ensemble", {
      enable_ensemble_panel: "Ask all three models and blend them (blind forecaster, rule lawyer, supervisor)",
      market_blend_weight_ai: "Weight of the AI in the blend with the market price (0 to 1)",
      enable_endgame_data_bonds: "Scan for near-resolution markets backed by official data",
      enable_structural_scanner: "Scan for structural mispricing across related markets",
    });
    connections(research, s, "Research", {
      enable_rss_news: "Enable RSS news", extra_rss_feeds: "Extra RSS feeds (comma separated)",
      searxng_base_url: "SearXNG URL", tavily_api_key: "Tavily API key",
      exa_api_key: "Exa API key", brave_api_key: "Brave API key",
    });
    connections(notifications, s, "Notifications", {
      telegram_bot_token: "Telegram bot token", telegram_chat_id: "Chat ID", telegram_user_id: "User ID",
      enable_telegram_withdrawals: "Allow Telegram withdrawal confirmation for known addresses",
      webhook_url: "Webhook URL",
    });
    connections(wallet, s, "Wallet", {
      default_withdraw_address: "Default withdrawal address",
      polymarket_funder_address: "Funding holder address", polymarket_verified_eoa: "Independently verified EOA address",
      polymarket_allow_approvals: "Allow maximum pUSD trading approvals and amount-limited conversions",
      polymarket_allow_operator_approvals: "Allow operator approvals for all positions on this ledger",
    });
    wallet.append(h("p.dim.hint", {}, "Change funding and approvals in paper mode. Verify eligibility independently before entering an EOA address."),
      h("a.button", { href: "#/wallet" }, "Open Wallet"));
    on("wallet", (w) => {
      if (!w.has_wallet || s.readonly.has_wallet) return;
      s.readonly.has_wallet = true;
      api.settings().then((latest) => {
        const holder = document.getElementById("set-polymarket_funder_address");
        if (!holder.value) holder.value = latest.mutable.polymarket_funder_address;
      }, (err) => { formError.textContent = err.message; });
    });
  }, (err) => { formError.textContent = err.message; });
  function draw(s) {
    current = s.mutable;
    form.replaceChildren(...Object.keys(LABELS).filter((k) => k in current).map((k) => {
      const [label, hint] = LABELS[k], v = current[k], id = `set-${k}`;
      return typeof v === "boolean"
        ? h("label.check", { for: id }, h("input", { id, name: k, type: "checkbox", checked: v }), label)
        : [h("label", { for: id }, h("b", {}, label), hint), h("input", { id, name: k, inputmode: "decimal", required: true, autocomplete: "off", value: String(v) })];
    }).flat(), h("div.actions", {}, h("button.primary", { type: "submit" }, "Review changes")));
    readonly.replaceChildren(...Object.entries(s.readonly).flatMap(([k, v]) => [h("dt", {}, words(k)),
      h("dd.mono", {}, Array.isArray(v) ? v.join(", ") || "—" : v === true ? "yes" : v === false ? "no" : v == null || v === "" ? "—" : String(v))]));
  }
  form.addEventListener("submit", (e) => {
    e.preventDefault();
    formError.textContent = saved.textContent = "";
    const changes = {};
    for (const el of form.elements) {
      if (!el.name || !(el.name in current)) continue;
      const old = current[el.name];
      const v = el.type === "checkbox" ? el.checked : Number(el.value.trim());
      if (typeof v === "number" && !Number.isFinite(v)) { formError.textContent = `${LABELS[el.name][0]}: enter a number.`; el.focus(); return; }
      if (v !== old) changes[el.name] = v;
    }
    if (!Object.keys(changes).length) { saved.textContent = "Nothing changed."; return; }
    review(changes);
  });
  function review(changes) {
    const live = real(state.engine?.mode), error = h("p.error", { role: "alert" });
    const pw = live && h("input", { id: "settings-pw", type: "password", autocomplete: "current-password" });
    const go = h("button.primary", { type: "submit" }, "Save");
    sheet(h("form", { onsubmit: async (e) => {
      e.preventDefault();
      go.disabled = true;
      error.textContent = "";
      try {
        const r = await api.saveSettings(changes, pw ? pw.value : "");
        draw(r.settings);
        saved.textContent = `Saved ${r.changed.length} change${r.changed.length === 1 ? "" : "s"}.`;
        closeSheet();
      } catch (err) { error.textContent = err.message; go.disabled = false; }
    } }, band(), h("h2", {}, "Save these changes?"),
      h("table", {}, h("thead", {}, h("tr", {}, h("th", { scope: "col" }, "Setting"), h("th.num", { scope: "col" }, "Now"), h("th.num", { scope: "col" }, "New"))),
        h("tbody", {}, Object.entries(changes).map(([k, v]) => h("tr", {}, h("th", { scope: "row" }, LABELS[k]?.[0] ?? words(k)), h("td.num", {}, String(current[k])), h("td.num", {}, String(v)))))),
      pw && [h("label", { for: "settings-pw" }, "Dashboard password, needed if this loosens a risk limit"), pw],
      error, h("div.actions", {}, go, h("button.quiet", { type: "button", onclick: closeSheet }, "Keep the old values"))));
  }

  function switchTo(next) {
    const error = h("p.error", { role: "alert" }), caps = gate?.canary;
    const pw = h("input", { id: "mode-pw", type: "password", required: true, autocomplete: "current-password" });
    const go = h("button.primary", { type: "submit" }, { paper: "Switch to paper", shadow: "Switch to shadow", canary: "Arm the canary", live: "Switch to live trading" }[next]);
    const text = {
      paper: ["Go back to paper?", "New trades become simulated. Open requests from this mode are closed, and the views show paper figures only."],
      shadow: ["Switch to shadow?", "The bot records what it would trade at live prices and sends no orders. Open requests from this mode are closed."],
      canary: ["Arm the $100 canary?", `The bot trades real money from the Wallet tab inside the canary caps${caps ? `: ${money(caps.bankroll)} in total, ${money(caps.order_risk)} per order` : ""}. It stops for the day at the canary loss limit.`],
      live: ["Trade with real money?", "The bot will place real orders from the wallet on the Wallet tab. Open requests from this mode are closed, and the views show live figures only."],
    }[next];
    sheet(h("form", { onsubmit: async (e) => {
      e.preventDefault();
      go.disabled = true;
      error.textContent = "";
      try { await (next === "canary" ? api.armCanary(pw.value) : api.switchMode(next, pw.value)); closeSheet(); } catch (err) { error.textContent = err.message; go.disabled = false; }
    } }, band(), h("h2", {}, text[0]), h("p", {}, text[1]),
      h("label", { for: "mode-pw" }, "Dashboard password"), pw, error,
      h("div.actions", {}, go, h("button.quiet", { type: "button", onclick: closeSheet }, `Stay in ${state.engine?.mode ?? "this mode"}`))));
  }

  // The live slice holds the newest events; a level filter or "Show older" reads the log directly.
  let level = "", paged = false, rows = [];
  const drawLog = (done) => {
    log.replaceChildren(...rows.map((r) => h(`li.${r.level}`, {}, stamp(r.at), " ", h("b", {}, r.actor || r.source), ` ${r.message}`)));
    older.hidden = done;
  };
  async function fetchLog(more) {
    older.disabled = true;
    logError.textContent = "";
    try {
      const got = await api.log({ level, before: more ? rows.at(-1)?.id : null, limit: 50 });
      rows = more ? [...rows, ...got] : got;
      paged ||= more;
      drawLog(got.length < 50);
    } catch (err) { logError.textContent = err.message; }
    older.disabled = false;
  }
  on("log", (latest) => {
    if (level || paged) return;
    rows = latest;
    drawLog(latest.length < 50);
  });
  levels.addEventListener("change", () => {
    level = levels.value;
    paged = false;
    if (level) fetchLog(false);
    else { rows = state.log ?? []; drawLog(rows.length < 50); }
  });
  older.addEventListener("click", () => fetchLog(true));

  theme.value = localStorage.getItem("theme") ?? "";
  theme.addEventListener("change", () => {
    if (theme.value) localStorage.setItem("theme", theme.value);
    else localStorage.removeItem("theme");
    applyTheme();
  });
  api.me().then((m) => { user.textContent = `Signed in as ${m.username}.`; }, () => {});
  load();
}

export function applyTheme() {
  const t = localStorage.getItem("theme");
  if (t) document.documentElement.dataset.theme = t;
  else delete document.documentElement.dataset.theme;
}

function check(c) {
  const name = h("h3"), detail = h("p"), st = h("b"), at = h("span.dim"), error = h("p.error", { role: "alert" });
  const test = c.testable && h("button.quiet", { type: "button", onclick: async () => {
    test.disabled = true;
    error.textContent = "";
    try { await api.testConnection(c.id); } catch (err) { error.textContent = err.message; }
    test.disabled = false;
  } }, "Test");
  const el = h("article.check", {}, h("div", {}, name, detail, error), h("div.actions", {}, st, test), at);
  el.update = (v) => {
    el.dataset.state = v.state;
    name.textContent = v.name;
    detail.textContent = v.detail;
    st.textContent = WORD[v.state] ?? v.state;
    at.textContent = v.at ? `Checked ${span(now() - v.at)} ago${v.ms != null ? `, ${v.ms} ms` : ""}` : "";
    if (test) test.setAttribute("aria-label", `Test ${v.name}`);
  };
  return el;
}
