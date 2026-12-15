const usd = new Intl.NumberFormat("en-US", { minimumFractionDigits: 2, maximumFractionDigits: 2 });
const sign = (n) => (n > 0 ? "+" : n < 0 ? "−" : "");
const none = (v) => v == null || Number.isNaN(v);

export const money = (n) => (none(n) ? "—" : `${n < 0 ? "−" : ""}$${usd.format(Math.abs(n))}`);
export const gain = (n) => (none(n) ? "—" : `${sign(Math.round(n * 100))}$${usd.format(Math.abs(n))}`);
export const cents = (p) => (none(p) ? "—" : `${(p * 100).toFixed(1)}¢`);
export const pct = (p, d = 0) => (none(p) ? "—" : `${(p * 100).toFixed(d)}%`);
export const gainPct = (p) => (none(p) || !Number.isFinite(p) ? "" : `${sign(p)}${Math.abs(p * 100).toFixed(1)}%`);
export const points = (p) => (none(p) ? "—" : `${sign(p)}${Math.abs(p * 100).toFixed(1)} pts`);
export const tone = (n) => (Math.round(n * 100) > 0 ? "up" : Math.round(n * 100) < 0 ? "down" : "");
export const qty = (n, d = 2) => (none(n) ? "—" : Number(n).toLocaleString("en-US", { maximumFractionDigits: d }));

export function span(s) {
  s = Math.max(0, Math.round(s));
  if (s < 60) return `${s}s`;
  if (s < 3600) return `${Math.floor(s / 60)}m`;
  if (s < 86400) return `${Math.floor(s / 3600)}h ${Math.floor((s % 3600) / 60)}m`;
  return `${Math.floor(s / 86400)}d ${Math.floor((s % 86400) / 3600)}h`;
}
export const mmss = (s) => `${Math.floor(Math.max(0, s) / 60)}:${String(Math.floor(Math.max(0, s) % 60)).padStart(2, "0")}`;
export const when = (t) => new Date(t * 1000).toLocaleString([], { day: "numeric", month: "short", hour: "2-digit", minute: "2-digit" });
/** Full address in groups of four. Never shortened: look-alike addresses match at both ends. */
export const groups = (a) => ["0x", ...a.slice(2).match(/.{1,4}/g)];
export const words = (code) => String(code ?? "").replaceAll("_", " ");
