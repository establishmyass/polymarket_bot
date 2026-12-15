import { me } from "./api.js";
import { apply } from "./state.js";

const STALE_MS = 40_000; // the server sends at least a clock every 15 s
let es, retry, lastAt = 0, wait = 1000;

export function connect() {
  clearTimeout(retry);
  es?.close();
  es = new EventSource("/api/events");
  es.onmessage = (e) => {
    lastAt = Date.now();
    wait = 1000;
    apply({ link: { live: true, at: lastAt }, ...JSON.parse(e.data) });
  };
  es.onerror = () => {
    offline();
    if (es.readyState !== EventSource.CLOSED) return; // the browser is already retrying
    // Any HTTP error (502 while the container restarts, 401) ends an EventSource for good.
    me().catch(() => {}); // a 401 here shows the sign-in form
    retry = setTimeout(connect, wait);
    wait = Math.min(wait * 2, 30_000);
  };
}

/** Signed out: stop for good until the next sign-in. */
export function disconnect() {
  clearTimeout(retry);
  es?.close();
  es = undefined;
  lastAt = 0;
}

const offline = () => apply({ link: { live: false, at: lastAt } });
const checkStale = () => { if (es && lastAt && Date.now() - lastAt > STALE_MS) { offline(); connect(); } };
setInterval(checkStale, 10_000);
document.addEventListener("visibilitychange", () => document.hidden || checkStale());
