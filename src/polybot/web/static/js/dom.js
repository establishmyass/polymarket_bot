import { groups, when } from "./format.js";

const NS = "http://www.w3.org/2000/svg";
const SVG = new Set(["svg", "g", "line", "path", "rect", "circle", "title"]);
const reduced = matchMedia("(prefers-reduced-motion: reduce)");

/** Headlines, market titles and AI text are untrusted: only web links may become hrefs. */
function webUrl(u) {
  if (typeof u === "string" && u.startsWith("#/")) return u;
  try {
    const url = new URL(u);
    return /^https?:$/.test(url.protocol) && !url.username && !url.password ? url.href : "#";
  } catch { return "#"; }
}

/** h("button.primary", { type: "button", onclick: fn }, "Send"). Strings become text nodes, never HTML. */
export function h(spec, props, ...kids) {
  const [tag, ...cls] = spec.split(".");
  const el = SVG.has(tag) ? document.createElementNS(NS, tag) : document.createElement(tag);
  if (cls.length) el.setAttribute("class", cls.join(" "));
  for (const [k, v] of Object.entries(props ?? {})) {
    if (v == null || v === false) continue;
    if (k.startsWith("on")) el.addEventListener(k.slice(2), v);
    else el.setAttribute(k, k === "href" ? webUrl(v) : v === true ? "" : v);
  }
  el.append(...kids.flat(Infinity).filter((k) => k != null && k !== false));
  return el;
}

/** Keyed rows are created once and updated in place, so live data never steals focus, scroll or selection. */
export function sync(parent, items, key, create) {
  const old = parent.rows ?? new Map();
  const next = new Map();
  let prev = null;
  for (const item of items) {
    const row = old.get(key(item)) ?? create(item);
    row.update?.(item);
    const at = prev ? prev.nextSibling : parent.firstChild;
    if (row !== at) parent.insertBefore(row, at);
    next.set(key(item), (prev = row));
  }
  for (const [k, row] of old) if (!next.has(k)) row.remove();
  parent.rows = next;
}

/** Write only when the visible string changes; wash the cell once, in the direction of the move. */
export function tick(el, text, value) {
  if (el.textContent === text) return;
  const dir = Math.sign(value - (el.was ?? value));
  el.textContent = text;
  el.was = value;
  if (dir && !reduced.matches) el.animate([{ backgroundColor: `var(--${dir > 0 ? "gain" : "loss"}-wash)` }, { backgroundColor: "transparent" }], 900);
}

/** Local time on screen, UTC in the datetime attribute. */
export const stamp = (t) => (t == null ? h("span.dim", {}, "—") : h("time", { datetime: new Date(t * 1000).toISOString() }, when(t)));

/** A whole address in groups of four, never shortened. */
export const address = (a) => h("p.address.mono", { "aria-label": a }, groups(a).map((g) => h("span", {}, g)));

const sheetEl = document.querySelector("#sheet");
/** The dialog for every decision that is not a withdrawal: close, merge, settings, mode, resume. */
export function sheet(...kids) {
  sheetEl.replaceChildren(...kids.filter(Boolean));
  if (!sheetEl.open) sheetEl.showModal();
}
export const closeSheet = () => sheetEl.close();
