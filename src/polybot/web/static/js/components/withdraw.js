import { confirmWithdrawal, prepareWithdrawal, rejectWithdrawal } from "../api.js";
import { now } from "../clock.js";
import { address, h } from "../dom.js";
import { mmss } from "../format.js";
import { on, state } from "../state.js";
import { modeBand, real } from "./header.js";

const dialog = document.querySelector("#withdraw");
on("wallet", (w) => { if (w.withdraw_blocked) dialog.close(); });
const show = (...kids) => { dialog.replaceChildren(...kids.filter(Boolean)); if (!dialog.open) dialog.showModal(); };
const cancel = (label = "Cancel") => h("button.quiet", { type: "button", onclick: () => dialog.close() }, label);

/** Two steps: the server checks the draft, then you approve exactly what it read back. */
export function openWithdraw({ amount = null, action_id = null } = {}) {
  const live = real(state.engine?.mode);
  const error = h("p.error", { role: "alert" });
  const to = h("input.mono", { id: "to", name: "to", required: true, autocomplete: "off", autocapitalize: "off", spellcheck: "false", placeholder: "0x…", value: state.wallet?.default_to ?? "" });
  const sum = h("input", { id: "amount", name: "amount", required: true, inputmode: "decimal", value: amount == null ? "" : Number(amount).toFixed(2) });
  const next = h("button.primary", { type: "submit" }, "Review");
  show(h("form", { onsubmit: async (e) => {
    e.preventDefault();
    error.textContent = "";
    next.disabled = true;
    try { review(await prepareWithdrawal({ to: to.value.trim(), amount: sum.value.trim(), action_id })); } catch (err) { error.textContent = err.message; next.disabled = false; }
  } }, h("p.band", {}, ...modeBand(state.engine?.mode)), h("h2", {}, live ? "Send money to a wallet" : "Practise sending to a wallet"),
    h("label", { for: "to" }, "Polygon address"), to,
    h("label", { for: "amount" }, live ? "Amount in USDC.e" : "Simulated amount in pUSD"), sum,
    live && h("p.dim", {}, "Arrives as USDC.e on Polygon. If this is an exchange address, check that it accepts USDC.e on Polygon."),
    error, h("div.actions", {}, next, cancel())));
}

/** The review card: full address in groups of four, the checks, a countdown, and the password in live. */
export function review(w) {
  const live = real(w.mode);
  const error = h("p.error", { role: "alert" }), left = h("span");
  const pw = live && h("input", { id: "pw", type: "password", required: true, autocomplete: "current-password" });
  const send = h("button.primary", { type: "submit" }, `${live ? "Send" : "Simulate sending"} ${w.amount} ${w.token}`);
  const countdown = () => {
    const expired = now() > w.expires_at;
    left.textContent = expired ? "0:00. It has expired; start again." : mmss(w.expires_at - now());
    if (expired) send.disabled = true;
  };
  countdown();
  const t = setInterval(countdown, 250);
  dialog.addEventListener("close", () => clearInterval(t), { once: true });
  show(h("form", { onsubmit: async (e) => {
    e.preventDefault();
    send.disabled = true;
    error.textContent = "";
    try { done(await confirmWithdrawal(w.id, pw ? pw.value : "")); } catch (err) { error.textContent = err.message; send.disabled = now() > w.expires_at; }
  } }, h("p.band", {}, ...modeBand(w.mode)), h("h2", {}, `Send ${w.amount} ${w.token}?`),
    h("p", {}, "To this Polygon address. Compare every group with your wallet; transfers cannot be undone."),
    address(w.to),
    h("ul.checks", {}, w.checks.map((c) => h(`li.${c.ok ? "ok" : "warn"}`, {}, c.text))),
    pw && h("label", { for: "pw" }, "Dashboard password"), pw, error,
    h("div.actions", {}, send, h("button.quiet", { type: "button", onclick: async () => {
      try { await rejectWithdrawal(w.id); } catch { /* already expired or handled: nothing to send either way */ }
      dialog.close();
    } }, "Don’t send")),
    h("p.dim", {}, "This request expires in ", left)));
}

const OUTCOME = {
  confirmed: "Confirmed.",
  sent: "Sent. Waiting for Polygon to confirm it.",
  sending: "The bot could not tell whether it was sent. Check the transaction log before trying again.",
  failed: "Nothing was sent.",
};

function done(w) {
  const paper = w.mode === "paper";
  show(h("p.band", {}, ...modeBand(w.mode)),
    h("h2", {}, w.status === "failed" ? "Not sent" : `${w.amount} ${w.token} ${paper ? "sent (simulated)" : w.status}`),
    h("p", {}, paper && w.status === "confirmed" ? "The simulated balance went down. No real money moved." : OUTCOME[w.status] ?? w.status),
    w.error && h("p.error", {}, w.error),
    w.tx && h("p.mono.tx", {}, w.tx),
    h("div.actions", {}, h("button.primary", { type: "button", onclick: () => dialog.close() }, "Done")));
}
