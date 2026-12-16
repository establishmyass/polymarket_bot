import { resolveAction } from "../api.js";
import { now } from "../clock.js";
import { h, sync } from "../dom.js";
import { span } from "../format.js";
import { on, state } from "../state.js";
import { openWithdraw } from "./withdraw.js";

export function inbox(root) {
  const list = h("div.cards");
  const setup = h("article.card.setup", { hidden: true },
    h("div", {}, h("h3", {}, "Connect an AI provider to start forecasting"),
      h("p.dim", {}, "Use a subscription plan or an API key. Forecasting is off until you connect.")),
    h("a.button", { href: "#/system" }, "Open AI Setup"));
  root.append(h("h2", {}, "Needs you"), setup, list);
  const show = () => {
    setup.hidden = state.engine?.ai_configured !== false || !["", "#/desk", "#/"].includes(location.hash);
    root.hidden = setup.hidden && !state.inbox?.length;
  };
  on("inbox", (items) => { sync(list, items, (i) => i.id, card); show(); });
  on("wallet", (w) => list.querySelectorAll("button.primary").forEach((b) => { b.hidden = !!w.withdraw_blocked; }));
  on("engine", show);
  addEventListener("hashchange", show);
}

function card(item) {
  const error = h("p.error", { role: "alert" }), asked = h("p.dim");
  // The card goes when the server's next inbox says so, never before.
  const resolve = (action, label) => h("button.quiet", { type: "button", onclick: async (e) => {
    const b = e.currentTarget;
    b.disabled = true;
    error.textContent = "";
    try { await resolveAction(item.id, action); } catch (err) { error.textContent = err.message; b.disabled = false; }
  } }, label);
  const actions = item.kind === "PROFIT_AVAILABLE"
    ? [h("button.primary", { type: "button", hidden: !state.wallet || !!state.wallet.withdraw_blocked, onclick: () => openWithdraw({ amount: item.amount, action_id: item.id }) }, "Send to a wallet…"),
      resolve("compound", "Keep compounding"), resolve("snooze", "Ask me tomorrow")]
    : item.kind === "ADD_GAS"
      ? [h("a.button", { href: "#/wallet" }, "Show deposit address"), resolve("snooze", "Ask me tomorrow"), resolve("dismiss", "Dismiss")]
      : [resolve("dismiss", "Dismiss"), resolve("snooze", "Ask me tomorrow")];
  const el = h("article.card", { id: `inbox-${item.id}`, tabindex: -1 },
    h("h3", {}, h("a", { href: `#/inbox/${item.id}` }, item.title)), item.body && h("p", {}, item.body), asked, error, h("div.actions", {}, actions));
  el.update = (i) => (asked.textContent = `Asked ${span(now() - i.created)} ago`);
  return el;
}
