import { decision, decisions as fetchDecisions } from "../api.js";
import { ruler } from "../components/ruler.js";
import { h, stamp, sync } from "../dom.js";
import { cents, gain, money, pct, points, qty, words } from "../format.js";
import { on, state } from "../state.js";

const dialog = document.querySelector("#inspector");
const PAGE = 20;
const OUTCOMES = { "": "All", traded: "Traded", skipped: "Skipped" };
const FRACTION = { 0.25: "¼", 0.5: "½", 0.75: "¾", 1: "Full" };
const CAPS = {
  MAX_TRADE_USD: "your trade limit",
  MAX_MARKET_EXPOSURE_USD: "your limit per market",
  MAX_EVENT_EXPOSURE_USD: "your limit per event",
  MAX_CATEGORY_EXPOSURE_PCT: "your limit per category",
  MAX_TOTAL_EXPOSURE_PCT: "your total exposure limit",
  MAX_DAILY_LOSS_USD: "the daily loss limit",
};
/** How each check's value and limit read; unknown checks show plain numbers. */
const CHECKS = {
  spread: ["Spread", cents],
  liquidity: ["Liquidity", money],
  volume: ["Traded in the last day", money],
  edge: ["Edge after costs", points],
  confidence: ["AI confidence", (v) => pct(v)],
  cited_evidence_departure: ["Cited evidence", (v) => typeof v === "object" && v
    ? `${pts(v.departure)} · ${v.citations} cited` : pts(v)],
  hours_to_end: ["Hours until it ends", qty],
  days_to_end: ["Days until it ends", qty],
  price: ["Price", cents],
};

export function decisions(root) {
  const list = h("div.rows"), empty = h("p.dim"), error = h("p.error", { role: "alert" });
  const tabs = h("div.tabs", { role: "group", "aria-label": "Show decisions" });
  const older = h("button.quiet", { type: "button", onclick: () => load(true) }, "Show older");
  root.append(h("section.full", {}, h("h2", {}, "Decisions"), tabs, empty, list, error, h("div.actions", {}, older)));

  // Unfiltered and not paged, the list is the live slice; otherwise new decisions are added on top.
  let outcome = "", rows = [], paged = false, done = true, mode;
  const draw = () => {
    sync(list, rows, (d) => `${d.id}:${d.action}`, row);
    empty.hidden = rows.length > 0;
    empty.textContent = outcome ? `No ${outcome} decisions yet.` : "No decisions yet. The AI looks at markets that pass your filters on each scan.";
    older.hidden = done;
  };
  const press = (key) => { for (const b of tabs.children) b.setAttribute("aria-pressed", String(b.dataset.key === key)); };
  async function load(more) {
    older.disabled = true;
    error.textContent = "";
    try {
      const got = await fetchDecisions({ outcome, before: more ? rows.at(-1)?.id : null, limit: PAGE });
      rows = more ? [...rows, ...got.filter((d) => !rows.some((r) => r.id === d.id))] : got;
      paged ||= more;
      done = got.length < PAGE;
      draw();
    } catch (err) { error.textContent = err.message; }
    older.disabled = false;
  }
  for (const [key, label] of Object.entries(OUTCOMES)) {
    tabs.append(h("button.quiet", { type: "button", "data-key": key, "aria-pressed": String(key === outcome), onclick: () => {
      outcome = key;
      paged = false;
      press(key);
      if (key) load(false);
      else { rows = state.decisions ?? []; done = rows.length < PAGE; draw(); }
    } }, label));
  }
  on("decisions", (latest) => {
    if (state.engine?.mode !== mode) { // a mode switch starts over: views never mix paper and live
      mode = state.engine?.mode;
      outcome = "";
      paged = false;
      press("");
    }
    if (!outcome && !paged) {
      rows = latest;
      done = latest.length < PAGE;
    } else {
      const ids = new Set(latest.map((d) => d.id));
      rows = [...latest.filter((d) => !outcome || d.traded === (outcome === "traded")), ...rows.filter((d) => !ids.has(d.id))];
    }
    draw();
  });
}

function row(d) {
  const r = ruler();
  r.update(scale(d));
  return h("a.decision", { href: `#/decisions/${d.id}` },
    h("div.q", {}, h("h3", {}, d.q), h("p", {}, h("b", {}, d.action), ` ${d.why}`)),
    h("div.scale", {}, r, h("p.caption", {}, h("span", {}, `${d.side} market ${cents(d.mid)}`), h("span.ai", {}, `AI ${pct(d.ai, 1)}`))),
    stamp(d.at));
}

const pts = (x) => (x == null ? "—" : `${(x * 100).toFixed(1)} pts`); // a spread, so no sign
const plus = (...xs) => (xs.some((x) => x == null) ? null : xs.reduce((a, b) => a + b, 0));
/** All-in price: the ask plus fee and slippage per share, all for the side the bot would buy. */
const allIn = (d) => plus(d.maker_price ?? d.ask, d.fee ?? 0, d.slip ?? 0);

function scale(d) {
  const cost = allIn(d), need = plus(cost, d.min);
  return {
    label: `${d.side}: market ${cents(d.mid)}, all-in price ${cents(cost)}, needs ${cents(need)}, AI ${pct(d.ai, 1)}`,
    gaps: [{ from: d.mid, to: cost, kind: "cost" }, ...(d.ai != null && cost != null && d.ai > cost ? [{ from: cost, to: d.ai, kind: "edge" }] : [])],
    marks: [{ at: need, kind: "limit" }, { at: d.mid, kind: "now" }, { at: d.ai, kind: "ai" }],
  };
}

const line = (label, value, cls = "") => h(`tr${cls && `.${cls}`}`, {}, h("th", { scope: "row" }, label), h("td.num", {}, value));
const table = (...rows) => h("table", {}, h("tbody", {}, rows.filter(Boolean)));
const link = (url, text) => h("a", { href: url, rel: "noreferrer noopener", target: "_blank" }, text);

let opened = 0;
/** The inspector: what the bot saw and decided, from the figures saved at decision time. */
export async function inspect(id) {
  const ask = ++opened;
  const close = h("button.quiet", { type: "button", onclick: () => dialog.close() }, "Close");
  dialog.replaceChildren(h("header", {}, h("h2", {}, "Decision"), close), h("p.dim", {}, "Loading…"));
  if (!dialog.open) {
    dialog.showModal();
    dialog.addEventListener("close", () => location.hash.startsWith("#/decisions/") && history.replaceState(null, "", "#/decisions"), { once: true });
  }
  let d;
  try {
    d = await decision(id);
  } catch (err) {
    if (ask === opened) dialog.replaceChildren(h("header", {}, h("h2", {}, "Decision"), close), h("p.error", {}, err.message));
    return;
  }
  if (ask !== opened || !dialog.open) return; // another decision was opened, or this one closed, meanwhile
  dialog.replaceChildren(...[body(d, close)].flat(Infinity).filter((k) => k != null && k !== false));
}

function body(d, close) {
  const r = ruler(), cost = allIn(d), k = d.kelly ?? {}, why = d.rationale?.why_bullets ?? [], sources = d.sources ?? [];
  r.update(scale(d));
  const byId = new Map(sources.map((s) => [s.id, s]));
  const calibrated = d.raw != null && d.ai != null && Math.abs(d.raw - d.ai) > 1e-9;
  const m = d.model ?? {};
  const w = d.waterfall ?? {}, rules = d.rules ?? {}, votes = d.votes ?? [], ens = d.ensemble ?? {};
  // The AI wanted to act and the engine did not (or the panel abstained): say so first, not in the small print.
  const vetoed = d.llm_action && d.engine_action && d.llm_action !== d.engine_action;
  const steps = [["Market mid", w.mid], ["Extremized AI", w.extremized], [`Blended p* (${d.side})`, w.blended]];
  return [
    h("header", {}, h("h2", {}, d.q), close),
    (rules.hash || rules.oracle_kind) && h("p.rules", {}, h("span.badge", {}, rules.oracle_kind ? words(rules.oracle_kind) : "Rules"),
      rules.dispute_hazard != null ? ` Dispute hazard ${pct(rules.dispute_hazard, 1)}. ` : " ", rules.hash && h("span.mono", {}, `rules ${rules.hash.slice(0, 10)}`)),
    h("p.verdict", {}, h("b", {}, d.action), ` ${d.why}`),
    (vetoed || d.abstain) && h("p.veto", { role: "note" }, h("b", {}, d.abstain ? "Abstained. " : "Vetoed. "),
      d.llm_action ? `The AI panel said ${words(d.llm_action)}; the engine did ${words(d.engine_action)}.` : "",
      d.abstain ? ` Abstain code: ${words(d.abstain)}.` : ""),
    h("div.scale.big", {}, r,
      h("p.caption.axis-labels", { "aria-hidden": "true" }, h("span", {}, "0"), h("span", {}, "50¢"), h("span", {}, "100¢")),
      h("p.caption", {}, h("span", {}, `${d.side} market ${cents(d.mid)}`), h("span", {}, `needs ${cents(plus(cost, d.min))}`), h("span.ai", {}, `AI ${pct(d.ai, 1)}`))),

    steps.some(([, p], i) => i && p != null) && [
      h("h3", {}, "From market price to the bot’s probability"),
      table(...steps.map(([label, p], i) => line(label, [pct(p, 1), i && p != null && steps[i - 1][1] != null ? ` (${points(p - steps[i - 1][1])})` : ""])),
        line("Execution quote, all-in", cents(cost), "sum")),
    ],
    votes.length > 0 && [
      h("h3", {}, "The AI panel"),
      h("table.votes", {}, h("thead", {}, h("tr", {}, h("th", { scope: "col" }, "Role"), h("th.num", { scope: "col" }, "YES"), h("th.num", { scope: "col" }, "Confidence"), h("th.num", { scope: "col" }, "Said"))),
        h("tbody", {}, votes.map((v) => h("tr", {}, h("th", { scope: "row" }, words(v.role), h("span.dim", {}, ` ${[v.provider, v.model].filter(Boolean).join(", ")}`)),
          h("td.num", {}, pct(v.p_raw, 1)), h("td.num", {}, pct(v.confidence)),
          h("td.num", {}, words(v.recommended_action), v.rule_veto && [" ", h("span.failed", {}, "Rule veto")]))))),
      h("p.dim", {}, `Disagreement ${pts(ens.disagreement)}`, ens.uncertainty != null ? `, uncertainty ±${pts(ens.uncertainty)}` : "",
        ens.haircut ? `, dispute haircut ${pts(ens.haircut)}` : "", "."),
    ],

    h("h3", {}, "Is the gap big enough?"),
    table(
      calibrated && line("AI estimate, before calibration", pct(d.raw, 1)),
      line(calibrated ? "AI estimate, after calibration" : "AI estimate", pct(d.ai, 1)),
      line(d.maker_price == null ? `Best price to buy ${d.side} at` : `Maker bid for ${d.side}`, cents(d.maker_price ?? d.ask)),
      line("Trading fee", cents(d.fee)),
      line("Slippage at this size", cents(d.slip)),
      line("Edge after costs", points(d.edge), "sum"),
      line("You require", points(d.min))),

    d.traded && Object.keys(k).length > 0 && [
      h("h3", {}, "How much?"),
      table(
        line("Full Kelly", pct(k.full, 1)),
        line("Your fraction", FRACTION[k.fraction] ?? pct(k.fraction)),
        k.bankroll != null && line(`Of ${money(k.bankroll)}`, money(k.uncapped)),
        line(k.capped_by ? `Capped by ${CAPS[k.capped_by] ?? words(k.capped_by).toLowerCase()}` : "Stake", money(k.stake ?? d.stake), "sum")),
    ],

    d.checks?.length > 0 && [
      h("h3", {}, "Every check"),
      h("table", {}, h("thead", {}, h("tr", {}, h("th", { scope: "col" }, "Check"), h("th.num", { scope: "col" }, "Value"), h("th.num", { scope: "col" }, "Your limit"))),
        h("tbody", {}, d.checks.map((c) => {
          const [label, fmt] = CHECKS[c.id] ?? [c.label ?? words(c.id), (v) => (typeof v === "number" ? qty(v, 4) : Array.isArray(v) ? v.join(" – ") : String(v ?? "—"))];
          return h("tr", {}, h("th", { scope: "row" }, label, c.ok === false && [" ", h("span.failed", {}, "Failed")]),
            h("td.num", {}, fmt(c.value)), h("td.num", {}, fmt(c.limit)));
        }))),
    ],

    h("h3", {}, "Why the AI thinks so"),
    why.length ? h("ul", {}, why.map((b) => {
      const text = typeof b === "string" ? b : b.text;
      const refs = (typeof b === "string" ? [] : b.sources ?? []).filter((n) => byId.has(n)); // ids the AI made up are dropped
      return h("li", {}, text, refs.map((n) => [" ", link(byId.get(n).url, `[${n}]`)]));
    })) : h("p.dim", {}, "The AI gave no reasons."),
    list("Risks", d.rationale?.key_risks),
    list("What would change its mind", d.rationale?.invalidation_triggers),

    h("h3", {}, "Sources"),
    sources.length ? h("ol.sources", {}, sources.map((s) => h("li", { value: s.id }, link(s.url, s.title || s.url),
      h("span.dim", {}, ` ${[s.source, day(s.published_at)].filter(Boolean).join(", ")}`))))
      : h("p.dim", {}, "There were no sources: the AI forecast without news."),

    h("h3", {}, "What happened next"),
    d.orders?.length || d.positions?.length ? h("ul", {},
      (d.orders ?? []).map((o) => h("li", {}, `Order: ${o.side} ${qty(o.size)} ${o.outcome} at ${cents(o.price)}, ${qty(o.filled)} filled, ${words(o.status)}. `, stamp(o.at))),
      (d.positions ?? []).map((p) => h("li", {}, `Position: ${qty(p.shares)} ${p.outcome} at ${cents(p.entry)}, ${words(p.status)}`,
        p.status === "open" ? ". " : h("span", { class: p.realized > 0 ? "up" : p.realized < 0 ? "down" : "" }, `, ${gain(p.realized)}. `), stamp(p.closed ?? p.at))))
      : h("p.dim", {}, d.traded ? "No order was recorded." : "Nothing: it was skipped."),
    d.maker_scoring != null && h("p", {}, d.maker_scoring ? "The resting order earned maker rewards (scoring)." : "The resting order did not score for maker rewards."),

    h("p.dim", {}, [m.provider, m.name].filter(Boolean).join(", ") || "Unknown model",
      m.tokens_in ? `. ${qty(m.tokens_in, 0)} tokens in, ${qty(m.tokens_out, 0)} out` : "",
      m.cost ? `, about ${money(m.cost)}` : "", m.fallback ? ". The fallback model answered" : "", "."),
  ];
}

const day = (t) => {
  const d = t ? new Date(t) : null;
  // A bare date means that day everywhere; read in local time it would move a day west of UTC.
  const timeZone = /^\d{4}-\d{2}-\d{2}$/.test(t ?? "") ? "UTC" : undefined;
  return d && !Number.isNaN(d.getTime()) ? d.toLocaleDateString([], { day: "numeric", month: "short", year: "numeric", timeZone }) : null;
};
const list = (title, items) => items?.length > 0 && [h("h3", {}, title), h("ul", {}, items.map((t) => h("li", {}, String(t))))];
