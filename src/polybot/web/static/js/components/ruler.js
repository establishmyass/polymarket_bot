import { h } from "../dom.js";

const at = (p) => `${(Math.min(1, Math.max(0, p)) * 100).toFixed(2)}%`;

/** One 0-100¢ scale for every market. gaps: {from,to,kind}; marks: {at,kind}. Missing figures are left out. */
export function ruler() {
  const el = h("svg.ruler", { role: "img", height: 28 });
  el.update = ({ gaps = [], marks = [], label }) => {
    el.setAttribute("aria-label", label);
    el.replaceChildren(
      ...Array.from({ length: 11 }, (_, i) => h("line.grad", { x1: at(i / 10), x2: at(i / 10), y1: i % 5 ? 20 : 17, y2: 23 })),
      h("line.axis", { x1: "0%", x2: "100%", y1: 23, y2: 23 }),
      ...gaps.filter((b) => b.from != null && b.to != null)
        .map((b) => h(`rect.gap.${b.kind}`, { x: at(Math.min(b.from, b.to)), width: at(Math.abs(b.to - b.from)), y: 9, height: 14 })),
      ...marks.filter((m) => m.at != null).map((m) => h(`line.mark.${m.kind}`, { x1: at(m.at), x2: at(m.at), y1: m.kind === "limit" ? 11 : 3, y2: 27 })),
    );
  };
  return el;
}
