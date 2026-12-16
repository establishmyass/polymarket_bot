import { cancelOrder, closePosition, closeQuote, equity, mergePair } from "../api.js";
import { now } from "../clock.js";
import { band } from "../components/header.js";
import { profitChart } from "../components/profit-chart.js";
import { ruler } from "../components/ruler.js";
import { closeSheet, h, sheet, sync, tick } from "../dom.js";
import { cents, gain, gainPct, mmss, money, qty, span, tone, when } from "../format.js";
import { on, state } from "../state.js";

const RANGES = { "24h": "24h", "7d": "7 days", "30d": "30 days", all: "All" };
const STAGES = { paper: "Paper", shadow: "Shadow", canary: "$100 Canary", live: "Live" };
const RESULT = {
  requested: "Ended. Result requested",
  proposed: "Ended. Result proposed, waiting out the dispute window",
  disputed: "Ended. Result disputed",
  resolved: "Resolved. Waiting to be paid",
};

export function desk(root) {
  const total = h("p.hero"), split = h("p.dim"), chart = h("div.chart"), ranges = h("div.tabs", { role: "group", "aria-label": "Chart period" });
  const positions = h("div.rows"), noPositions = h("p.dim"), orders = h("div.rows"), noOrders = h("p.dim", {}, "No open orders.");
  const events = h("div.meters"), noEvents = h("p.dim", {}, "Nothing in the market."), risk = h("div.meters"), funnel = h("ol.funnel"), skips = h("p.dim"), scanAt = h("p.dim");
  const stages = h("ol.lifecycle", { "aria-label": "Trading stage" }, Object.entries(STAGES).map(([m, name]) => h("li", { "data-mode": m }, name)),
    h("li", {}, h("a", { href: "#/system" }, "Promotion gate")));
  on("engine", (e) => {
    for (const li of stages.children) {
      if (li.dataset.mode === e.mode) li.setAttribute("aria-current", "step");
      else li.removeAttribute("aria-current");
    }
  });
  root.append(
    h("section.wide", {}, stages, h("h2", {}, "Equity"), total, split, ranges, chart),
    h("section", {}, h("h2", {}, "Risk used"), risk, h("h3", {}, "By event"), noEvents, events),
    h("section.wide", {}, h("h2", {}, "Open positions"), noPositions, positions),
    h("section", {}, h("h2", {}, "Last scan"), scanAt, funnel, skips, h("h2", {}, "Open orders"), noOrders, orders));

  let range = "24h", loadedAt = 0;
  const loadChart = () => {
    loadedAt = Date.now();
    equity(range).then((e) => chart.replaceChildren(profitChart(e)), (err) => chart.replaceChildren(h("p.error", {}, err.message)));
  };
  for (const [key, label] of Object.entries(RANGES)) {
    ranges.append(h("button.quiet", { type: "button", "aria-pressed": String(key === range), onclick: (e) => {
      range = key;
      for (const b of ranges.children) b.setAttribute("aria-pressed", String(b === e.currentTarget));
      loadChart();
    } }, label));
  }

  let acc, exp;
  const drawRisk = () => {
    if (!acc || !exp) return;
    sync(risk, [
      { name: "Lost today", used: Math.max(0, -acc.today), cap: acc.daily_limit },
      { name: "In the market", used: exp.total, cap: exp.cap },
    ], (r) => r.name, meter);
    sync(events, exp.events.map((e) => ({ name: e.name, used: e.usd, cap: exp.event_cap })), (r) => r.name, meter);
    noEvents.hidden = exp.events.length > 0;
  };
  on("account", (a) => {
    acc = a;
    total.textContent = money(a.equity);
    split.textContent = `${money(a.cash)} cash, ${money(a.positions)} in positions at today’s bids. `
      + (a.closed ? `${a.wins} of ${a.closed} closed trades made money.` : "No closed trades yet.");
    drawRisk();
    if (Date.now() - loadedAt > 60_000) loadChart(); // new equity readings arrive with account changes
  });
  on("exposure", (e) => { exp = e; drawRisk(); });

  on("positions", (rows) => sync(positions, rows, (p) => p.id, position));
  const empty = () => {
    const e = state.engine;
    noPositions.hidden = !!state.positions?.length;
    noPositions.textContent = `No open positions.${e?.state === "running" && e.next_scan_at ? ` Next scan in ${mmss(e.next_scan_at - now())}.` : ""}`;
  };
  on("positions", empty);
  on("engine", empty);
  setInterval(empty, 1000);

  on("orders", (rows) => {
    sync(orders, rows, (o) => o.id, order);
    noOrders.hidden = rows.length > 0;
  });
  on("scan", (s) => {
    if (!s) {
      scanAt.textContent = "No scan has run yet.";
      funnel.replaceChildren();
      skips.textContent = "";
      return;
    }
    scanAt.textContent = s.running ? "Scanning now…" : `Finished ${when(s.at)}.${s.error ? ` It stopped early: ${s.error}` : ""}`;
    const max = Math.log((s.steps[0]?.[1] ?? 0) + 1) || 1;
    sync(funnel, s.steps.map(([name, n]) => ({ name, n, max })), (r) => r.name, (r) => {
      const n = h("b"), bar = h("rect", { height: "100%" });
      return Object.assign(h("li", {}, h("span", {}, r.name), n, h("svg.track", { "aria-hidden": "true" }, bar)), { update: (v) => {
        n.textContent = v.n.toLocaleString("en-US");
        bar.setAttribute("width", `${(Math.log(v.n + 1) / v.max) * 100}%`);
      } });
    });
    skips.textContent = s.skips.length ? `Most common reasons to skip: ${s.skips.map(([why, n]) => `${why.toLowerCase()} (${n})`).join(", ")}.` : "";
  });
}

/** A used-of-limit bar; amber from 80%, red when full. */
export function meter(row) {
  const fig = h("span"), bar = h("rect", { height: "100%" });
  const el = h("div.meter", {}, h("span", {}, row.name), fig, h("svg.track", { "aria-hidden": "true" }, bar));
  el.update = ({ used, cap, fmt = money }) => {
    fig.textContent = `${fmt(used)} of ${fmt(cap)}`;
    bar.setAttribute("width", `${cap > 0 ? Math.min(100, (used / cap) * 100) : 0}%`);
    el.dataset.level = used >= cap ? "full" : used >= cap * 0.8 ? "near" : "";
  };
  return el;
}

const endsText = (v) => v.ends == null ? "" : v.ends > now() ? `Ends in ${span(v.ends - now())}` : RESULT[v.resolution] ?? "Ended. Waiting for the result";

function position(p) {
  const pair = p.kind === "pair";
  let current = p;
  const r = ruler(), bought = h("span.num"), nowAt = h("b.num"), asOf = h("span.stale"), pnl = h("b.num"), rel = h("span.num"), ends = h("span.dim");
  const caption = h("p.caption"), stopAt = h("span"), takeAt = h("span");
  caption.append(stopAt, takeAt);
  const el = h("article.position", {},
    h("div.q", {}, h("h3", {}, p.q), h("p", {}, h("span.side", {}, pair ? "YES + NO pair" : p.side), " ", ends)),
    pair ? h("p.locked", {}, "Both sides held. Pays $1.00 a pair whatever happens.") : h("div.scale", {}, r, caption),
    h("div.figs", {}, h("span.dim", {}, "Bought"), bought, h("span.dim", {}, "Now"), h("span", {}, nowAt, asOf), h("span.dim", {}, "Profit"), pnl, rel),
    h("button.quiet", { type: "button", "aria-label": `${pair ? "Merge" : "Close"} ${p.q}`, onclick: () => (pair ? merge(current) : close(current)) }, pair ? "Merge…" : "Close…"));
  el.update = (v) => {
    current = v;
    const gained = v.shares * v.bid - v.cost;
    // Value uses the best bid: what closing would pay. Old bids are dimmed and dated.
    const every = state.engine?.loops?.find((l) => l.id === "guardian")?.every ?? 30;
    const stale = v.marked_at && now() - v.marked_at > 2 * every;
    bought.textContent = cents(v.entry);
    tick(nowAt, cents(v.bid), v.bid);
    nowAt.classList.toggle("stale", !!stale);
    asOf.textContent = stale ? ` as of ${when(v.marked_at)}` : "";
    tick(pnl, gain(gained), gained);
    rel.textContent = v.cost ? gainPct(gained / v.cost) : "";
    pnl.className = rel.className = `num ${tone(gained)}`;
    ends.textContent = endsText(v);
    if (pair) return;
    stopAt.textContent = v.stop != null ? `stop ${cents(v.stop)}` : "";
    takeAt.textContent = v.take != null ? `take ${cents(v.take)}` : "";
    r.update({
      label: `Bought at ${cents(v.entry)}, now ${cents(v.bid)}${v.stop != null ? `, stop ${cents(v.stop)}` : ""}${v.take != null ? `, take profit ${cents(v.take)}` : ""}`,
      gaps: [{ from: v.entry, to: v.bid, kind: gained < 0 ? "loss" : "gain" }],
      marks: [{ at: v.stop, kind: "limit" }, { at: v.take, kind: "limit" }, { at: v.entry, kind: "from" }, { at: v.bid, kind: "now" }],
    });
  };
  return el;
}

const line = (label, value, cls = "") => h(`tr${cls && `.${cls}`}`, {}, h("th", { scope: "row" }, label), h("td.num", {}, value));
const doneButton = () => h("div.actions", {}, h("button.primary", { type: "button", onclick: closeSheet }, "Done"));

/** Close shows an estimate first, sends a price floor, and blocks re-entry unless you untick it. */
async function close(p) {
  sheet(band(), h("h2", {}, "Close position"), h("p", {}, p.q), h("p.dim", {}, "Getting a price…"));
  let q;
  try {
    q = await closeQuote(p.id);
  } catch (err) {
    sheet(band(), h("h2", {}, "Close position"), h("p", {}, p.q), h("p.error", {}, err.message), doneButton());
    return;
  }
  const error = h("p.error", { role: "alert" });
  const block = h("input", { type: "checkbox", id: "block", checked: true });
  const go = h("button.primary", { type: "submit" }, `Sell ${qty(q.shares)} ${p.side}`);
  sheet(h("form", { onsubmit: async (e) => {
    e.preventDefault();
    go.disabled = true;
    error.textContent = "";
    try {
      const r = await closePosition(p.id, q.min_price, block.checked);
      sheet(band(), h("h2", {}, "Position closed"), h("p", {}, p.q),
        h("p", {}, `Sold ${qty(r.shares ?? q.shares)} ${p.side} at ${cents(r.price ?? q.price)}${r.proceeds != null ? ` for ${money(r.proceeds)}` : ""}.`), doneButton());
    } catch (err) { error.textContent = err.message; go.disabled = false; }
  } }, band(), h("h2", {}, "Close position"), h("p", {}, p.q),
    h("table", {}, h("tbody", {},
      line("Sell", `${qty(q.shares)} ${p.side}`), line("At about", cents(q.price)), line("Lowest price accepted", cents(q.min_price)),
      line("Trading fee", money(q.fee)), line("You get about", money(q.proceeds), "sum"), line("Profit since buying", gain(q.profit)))),
    h("label.check", { for: "block" }, block, "Don’t let the bot buy this market again"),
    error, h("div.actions", {}, go, h("button.quiet", { type: "button", onclick: closeSheet }, "Keep it"))));
}

async function merge(p) {
  const error = h("p.error", { role: "alert" });
  const go = h("button.primary", { type: "submit" }, `Merge ${qty(p.shares)} pairs`);
  sheet(h("form", { onsubmit: async (e) => {
    e.preventDefault();
    go.disabled = true;
    error.textContent = "";
    try {
      const r = await mergePair(p.ids[0]);
      sheet(band(), h("h2", {}, "Pair merged"), h("p", {}, `${qty(r.pairs ?? p.shares)} pairs became ${money(r.proceeds ?? p.shares)} of collateral.`), doneButton());
    } catch (err) { error.textContent = err.message; go.disabled = false; }
  } }, band(), h("h2", {}, "Merge YES + NO pair"), h("p", {}, p.q),
    h("p", {}, `Turns ${qty(p.shares)} YES + NO pairs back into ${money(p.shares)}, now, instead of waiting for the result. Closing only one side would break the hedge.`),
    error, h("div.actions", {}, go, h("button.quiet", { type: "button", onclick: closeSheet }, "Keep it"))));
}

function order(o) {
  const fill = h("span.dim"), error = h("p.error", { role: "alert" });
  const cancel = h("button.quiet", { type: "button", "aria-label": `Cancel order on ${o.q}`, onclick: async () => {
    cancel.disabled = true;
    error.textContent = "";
    try { await cancelOrder(o.id); cancel.textContent = "Cancelled"; } catch (err) { error.textContent = err.message; cancel.disabled = false; }
  } }, "Cancel");
  const el = h("article.order", {}, h("div", {}, h("h3", {}, o.q), h("p", {}, h("span.side", {}, o.side), ` ${qty(o.size)} at ${cents(o.price)} `, fill), error), cancel);
  el.update = (v) => {
    fill.textContent = `${v.filled ? `${qty(v.filled)} filled` : "not filled yet"}${v.expires ? `, expires in ${span(v.expires - now())}` : ""}`;
  };
  return el;
}
