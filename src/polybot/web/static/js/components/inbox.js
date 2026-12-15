import { resolveAction } from "../api.js";
import { now } from "../clock.js";
import { h, sync } from "../dom.js";
import { span } from "../format.js";
import { on } from "../state.js";
import { openWithdraw } from "./withdraw.js";

export function inbox(root) {
  const list = h("div.cards");
  root.append(h("h2", {}, "Needs you"), list);
  on("inbox", (items) => {
    root.hidden = !items.length;
    sync(list, items, (i) => i.id, card);
  });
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
    ? [h("button.primary", { type: "button", onclick: () => openWithdraw({ amount: item.amount, action_id: item.id }) }, "Send to a wallet…"),
      resolve("compound", "Keep compounding"), resolve("snooze", "Ask me tomorrow")]
    : item.kind === "ADD_GAS"
      ? [h("a.button", { href: "#/wallet" }, "Show deposit address"), resolve("snooze", "Ask me tomorrow"), resolve("dismiss", "Dismiss")]
      : [resolve("dismiss", "Dismiss"), resolve("snooze", "Ask me tomorrow")];
  const el = h("article.card", { id: `inbox-${item.id}`, tabindex: -1 },
    h("h3", {}, h("a", { href: `#/inbox/${item.id}` }, item.title)), item.body && h("p", {}, item.body), asked, error, h("div.actions", {}, actions));
  el.update = (i) => (asked.textContent = `Asked ${span(now() - i.created)} ago`);
  return el;
}
