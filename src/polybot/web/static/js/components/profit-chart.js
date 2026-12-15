import { h } from "../dom.js";
import { gain, when } from "../format.js";

const W = 1000, H = 150, DD = 34;

/** Profit with deposits and withdrawals taken out, and the drop from its peak underneath. */
export function profitChart({ points, gap_after }) {
  if (points.length < 2) return h("p.dim", {}, "No history yet. The chart starts after the next wallet syncs.");
  let peak = -Infinity;
  const rows = points.map((p) => {
    const pnl = p.equity - p.invested;
    peak = Math.max(peak, pnl);
    return { ...p, pnl, drop: pnl - peak };
  });
  const t0 = rows[0].t, t1 = rows.at(-1).t;
  const hi = Math.max(0, ...rows.map((r) => r.pnl)), lo = Math.min(0, ...rows.map((r) => r.pnl));
  const deepest = Math.min(-0.01, ...rows.map((r) => r.drop));
  const x = (t) => ((t - t0) / (t1 - t0 || 1)) * W;
  const y = (v) => 6 + ((hi - v) / (hi - lo || 1)) * (H - 12);
  const broken = (i) => i === 0 || rows[i].t - rows[i - 1].t > gap_after; // downtime is a hole, not a straight line
  const path = (f) => rows.map((r, i) => `${broken(i) ? "M" : "L"}${x(r.t).toFixed(1)} ${f(r).toFixed(1)}`).join("");
  const drops = rows.map((r, i) => {
    const next = rows[i + 1];
    if (!next || broken(i + 1)) return "";
    const d = (v) => H + 6 + (v / deepest) * (DD - 2);
    return `M${x(r.t).toFixed(1)} ${H + 6}L${x(r.t).toFixed(1)} ${d(r.drop).toFixed(1)}L${x(next.t).toFixed(1)} ${d(next.drop).toFixed(1)}L${x(next.t).toFixed(1)} ${H + 6}Z`;
  }).join("");

  const cross = h("line.cross", { y1: 0, y2: H + DD + 6, visibility: "hidden" });
  const svg = h("svg.profit", { viewBox: `0 0 ${W} ${H + DD + 6}`, preserveAspectRatio: "none", role: "img", tabindex: 0,
    "aria-label": `Profit ${gain(rows.at(-1).pnl)}, deepest drop from peak ${gain(deepest)}` },
    h("line.zero", { x1: 0, x2: W, y1: y(0), y2: y(0) }),
    h("path.drops", { d: drops }), h("path.line", { d: path((r) => y(r.pnl)) }), cross);
  const read = h("p.readout", { "aria-live": "off" });
  const show = (i) => {
    const r = rows[i ?? rows.length - 1];
    read.replaceChildren(h("b", { class: r.pnl < 0 ? "down" : "up" }, gain(r.pnl)), ` profit, ${gain(r.drop)} from peak`, h("span.dim", {}, ` ${when(r.t)}`));
    cross.setAttribute("visibility", i == null ? "hidden" : "visible");
    cross.setAttribute("x1", x(r.t)); cross.setAttribute("x2", x(r.t));
  };
  let cur = rows.length - 1;
  svg.addEventListener("pointermove", (e) => {
    const box = svg.getBoundingClientRect();
    const t = t0 + ((e.clientX - box.left) / box.width) * (t1 - t0);
    cur = rows.reduce((best, r, i) => (Math.abs(r.t - t) < Math.abs(rows[best].t - t) ? i : best), 0);
    show(cur);
  });
  svg.addEventListener("pointerleave", () => show());
  svg.addEventListener("blur", () => show());
  svg.addEventListener("keydown", (e) => {
    const step = { ArrowLeft: -1, ArrowRight: 1 }[e.key];
    if (step) { e.preventDefault(); show((cur = Math.min(rows.length - 1, Math.max(0, cur + step)))); }
  });
  show();
  return h("figure", {}, read, svg);
}
