import { rejectWithdrawal, transactions } from "../api.js";
import { now } from "../clock.js";
import { openWithdraw, review } from "../components/withdraw.js";
import { address, h, stamp, sync } from "../dom.js";
import { qty, when, words } from "../format.js";
import { on } from "../state.js";

const TOKENS = [
  ["pusd", "pUSD", "ready to trade"],
  ["usdce", "USDC.e", "wrapped into pUSD when the bot needs it"],
  ["usdc", "USDC", "native USDC can't be wrapped; swap it to USDC.e"],
  ["pol", "POL", "pays network fees"],
];
const STATUS = {
  pending: "Waiting for you",
  sending: "Sending. If this stays, check the transaction before trying again",
  sent: "Sent, waiting for Polygon to confirm",
  confirmed: "Confirmed",
  failed: "Failed. Nothing was sent",
  rejected: "Not sent",
  expired: "Expired. Nothing was sent",
};

export function wallet(root) {
  const balances = h("tbody"), synced = h("p.dim"), noBalances = h("p.dim");
  const sends = h("div.rows"), noSends = h("p.dim", {}, "No withdrawals yet.");
  const deposit = h("div"), chain = h("div.rows"), noChain = h("p.dim"), chainError = h("p.error", { role: "alert" });
  root.append(
    h("section.wide", {}, h("h2", {}, "Balances"), noBalances, h("table", {}, balances), synced,
      h("div.actions", {}, h("button.primary", { type: "button", onclick: () => openWithdraw() }, "Send to a wallet…"))),
    h("section", {}, h("h2", {}, "Add money"), deposit),
    h("section.wide", {}, h("h2", {}, "Withdrawals"), noSends, sends),
    h("section", {}, h("h2", {}, "On-chain transactions"), noChain, chainError, chain));

  let shown;
  on("wallet", (w) => {
    const b = w.balances;
    noBalances.hidden = !!b;
    noBalances.textContent = "Balances appear after the trading engine syncs the wallet.";
    balances.replaceChildren(...(b ? TOKENS.map(([key, name, note]) => {
      const low = key === "pol" && b.pol != null && b.pol < w.min_pol;
      return h("tr", {}, h("th", { scope: "row" }, name, " ", low
        ? h("span.flag", {}, `${qty(b.pol, 4)} POL left. Below ${qty(w.min_pol, 4)} the bot may not be able to redeem or send.`)
        : h("span.dim", {}, w.mode === "paper" && key === "pol" ? "no network fees in paper mode" : note)),
        h("td.num", {}, b[key] == null ? "—" : Number(b[key]).toLocaleString("en-US", { minimumFractionDigits: 2, maximumFractionDigits: key === "pol" ? 4 : 2 })));
    }) : []));
    synced.textContent = w.mode === "paper" ? "Paper balances: simulated money." : w.updated_at ? `Synced ${when(w.updated_at)}.` : "";

    if (shown !== `${w.mode} ${w.address}`) { // redraw only when it changes, so a copied address stays selected
      shown = `${w.mode} ${w.address}`;
      deposit.replaceChildren(...addMoney(w).filter(Boolean));
    }
    sync(sends, w.withdrawals, (x) => x.id, withdrawal);
    noSends.hidden = w.withdrawals.length > 0;
    loadChain();
  });

  let loading = false;
  async function loadChain() {
    if (loading) return;
    loading = true;
    try {
      const { chain: rows } = await transactions();
      chainError.textContent = "";
      noChain.hidden = rows.length > 0;
      noChain.textContent = "No transactions sent by the bot yet.";
      sync(chain, rows, (t) => t.id, (t) => h("article.tx-row", {}, h("div", {}, h("h3", {}, words(t.kind)),
        h("p", {}, `${words(t.status)}${t.nonce != null ? `, nonce ${t.nonce}` : ""}. `, stamp(t.updated_at ?? t.created_at)),
        t.tx_hash && h("p.mono.tx", {}, t.tx_hash))));
    } catch (err) { chainError.textContent = err.message; }
    loading = false;
  }
}

function addMoney(w) {
  if (!w.address) return [h("p.dim", {}, "No wallet is set up yet. Run polybot init-wallet on the server, or set the funder address in .env.")];
  const copied = h("span.dim", { role: "status" });
  return [
    w.mode === "paper" && h("p.flag", {}, "This is the wallet the bot trades from in live mode. Money sent here is real."),
    h("p", {}, "Send pUSD or USDC.e to this address, on the Polygon network only."),
    h("img.qr", { src: `/api/wallet/qr.svg?for=${encodeURIComponent(w.address)}`, alt: "QR code of the deposit address", width: 180, height: 180 }),
    address(w.address),
    h("div.actions", {}, h("button.quiet", { type: "button", onclick: async () => {
      try { await navigator.clipboard.writeText(w.address); copied.textContent = "Copied. Compare it with the groups above after pasting."; } catch { copied.textContent = "Copying is blocked here; select the address instead."; }
    } }, "Copy address"), copied),
    h("p.dim", {}, `Wallet type: ${words(w.wallet_type)}.`),
  ];
}

function withdrawal(x) {
  const head = h("h3"), status = h("p"), tx = h("p.mono.tx"), error = h("p.error", { role: "alert" }), actions = h("div.actions");
  const el = h("article.withdrawal", {}, head, address(x.to), status, tx, error, actions);
  el.update = (v) => {
    head.textContent = `${v.amount} ${v.token}`;
    status.replaceChildren(`${STATUS[v.status] ?? words(v.status)}. `, stamp(v.created));
    tx.textContent = v.tx ?? "";
    tx.hidden = !v.tx;
    error.textContent = v.error ?? "";
    const open = v.status === "pending" && v.expires_at > now();
    // Rebuilt only when the choice changes, so a click is never lost to a redraw.
    if (actions.open === open) return;
    actions.open = open;
    actions.replaceChildren(...(open ? [
      h("button.primary", { type: "button", onclick: () => review(v) }, "Review…"),
      h("button.quiet", { type: "button", onclick: async (e) => {
        const b = e.currentTarget;
        b.disabled = true;
        try { await rejectWithdrawal(v.id); } catch (err) { error.textContent = err.message; b.disabled = false; }
      } }, "Don’t send"),
    ] : []));
  };
  return el;
}
