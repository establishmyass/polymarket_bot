import { initWallet, rejectWithdrawal, transactions } from "../api.js";
import { now } from "../clock.js";
import { account, bridge, SIGNER_WARNING } from "../components/account.js";
import { openWithdraw, review } from "../components/withdraw.js";
import { address, closeSheet, h, sheet, stamp, sync } from "../dom.js";
import { qty, when, words } from "../format.js";
import { on, state } from "../state.js";

const TOKENS = [
  ["pusd", "pUSD", "ready to trade"],
  ["usdce", "USDC.e", "can be wrapped into pUSD"],
  ["usdc", "USDC", "native USDC requires a separate conversion"],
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
  const setup = h("div"), deposit = h("div"), chain = h("div.rows"), noChain = h("p.dim"), chainError = h("p.error", { role: "alert" });
  const send = h("button.primary", { type: "button", onclick: () => openWithdraw() }, "Send to a wallet…"), blocked = h("p.dim");
  const connection = h("section.wide");
  root.append(
    h("section.wide", {}, h("h2", {}, "Balances"), noBalances, h("table", {}, balances), synced, blocked, h("div.actions", {}, send)),
    h("section", {}, h("h2", {}, "Wallet setup"), setup, deposit),
    connection,
    h("section.wide", {}, h("h2", {}, "Withdrawals"), noSends, sends),
    h("section", {}, h("h2", {}, "On-chain transactions"), noChain, chainError, chain));

  const created = h("p.dim.hint", { role: "status" });
  const create = h("button.quiet", { type: "button", onclick: () => {
    const error = h("p.error", { role: "alert" });
    const confirm = h("button.primary", { type: "button", onclick: async () => {
      confirm.disabled = true;
      try {
        await initWallet();
        created.textContent = "Wallet created. Back up wallet.json and wallet.password securely. Keep both files private.";
        create.hidden = true;
        closeSheet();
      } catch (err) { error.textContent = err.message; confirm.disabled = false; }
    } }, "Create encrypted wallet");
    sheet(h("h2", {}, "Create a wallet on this server?"),
      h("p", {}, "The server will store the encrypted key and its password as private files. Anyone with both files can spend from the wallet. This does not enable live trading."),
      error, h("div.actions", {}, confirm, h("button.quiet", { type: "button", onclick: closeSheet }, "Cancel")));
  } }, "Create wallet");
  setup.append(create, created);
  account(connection);
  let shown;
  on("wallet", (w) => {
    // Session keys cannot withdraw at all, and shadow moves no money: no Send button to press.
    send.hidden = !!w.withdraw_blocked;
    blocked.textContent = w.withdraw_blocked ?? "";
    create.hidden = w.has_wallet || w.connection_mode === "session_key" || ["canary", "live"].includes(w.mode);
    if (w.has_wallet && !created.textContent) created.textContent = "A wallet is configured.";
    const b = w.balances;
    noBalances.hidden = !!b;
    noBalances.textContent = "Balances appear after the trading engine syncs the wallet.";
    balances.replaceChildren(...(b ? TOKENS.map(([key, name, note]) => {
      const low = key === "pol" && !w.gas_sponsored && b.pol != null && b.pol < w.min_pol;
      return h("tr", {}, h("th", { scope: "row" }, name, " ", low
        ? h("span.flag", {}, `${qty(b.pol, 4)} POL left. Below ${qty(w.min_pol, 4)} the bot may not be able to redeem or send.`)
        : h("span.dim", {}, key !== "pol" ? note : ["paper", "shadow"].includes(w.mode) ? `no network fees in ${w.mode} mode` : w.gas_sponsored ? "not needed: gas is sponsored for this wallet" : note)),
        h("td.num", {}, b[key] == null ? "—" : Number(b[key]).toLocaleString("en-US", { minimumFractionDigits: 2, maximumFractionDigits: key === "pol" ? 4 : 2 })));
    }) : []));
    synced.textContent = ["paper", "shadow"].includes(w.mode) ? `${w.mode === "paper" ? "Paper" : "Shadow"} balances: simulated money.` : w.updated_at ? `Synced ${when(w.updated_at)}.` : "";

    if (shown !== `${w.mode} ${w.connection_mode} ${w.address}`) { // redraw only when it changes, so a copied address stays selected
      shown = `${w.mode} ${w.connection_mode} ${w.address}`;
      deposit.replaceChildren(...addMoney(w).flat(Infinity).filter(Boolean));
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
  const v2 = ["session_key", "relayer_account", "builder_bot"].includes(w.connection_mode);
  if (!w.address) return [h("p.dim", {}, v2 ? "Deposit instructions appear once the Deposit Wallet holder is verified." : "Deposit instructions appear only for a verified live funding wallet.")];
  const copied = h("span.dim", { role: "status" });
  return [
    h("p", {}, "Send pUSD or USDC.e to this address, on the Polygon network only."),
    h("img.qr", { src: `/api/wallet/qr.svg?for=${encodeURIComponent(w.address)}`, alt: "QR code of the deposit address", width: 180, height: 180 }),
    address(w.address),
    h("div.actions", {}, h("button.quiet", { type: "button", onclick: async () => {
      try { await navigator.clipboard.writeText(w.address); copied.textContent = "Copied. Compare it with the groups above after pasting."; } catch { copied.textContent = "Copying is blocked here; select the address instead."; }
    } }, "Copy address"), copied),
    h("p.dim", {}, `Wallet type: ${words(w.wallet_type)}.`),
    w.signer && h("p.flag", {}, SIGNER_WARNING),
    bridge(),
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
    const blocked = !!state.wallet?.withdraw_blocked;
    // Rebuilt only when the choice changes, so a click is never lost to a redraw.
    if (actions.open === open && actions.blocked === blocked) return;
    actions.open = open;
    actions.blocked = blocked;
    actions.replaceChildren(...(open ? [
      h("button.primary", { type: "button", hidden: blocked, onclick: () => review(v) }, "Review…"),
      h("button.quiet", { type: "button", onclick: async (e) => {
        const b = e.currentTarget;
        b.disabled = true;
        try { await rejectWithdrawal(v.id); } catch (err) { error.textContent = err.message; b.disabled = false; }
      } }, "Don’t send"),
    ] : []));
  };
  return el;
}
