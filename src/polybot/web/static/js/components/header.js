import { control } from "../api.js";
import { now } from "../clock.js";
import { closeSheet, h, sheet } from "../dom.js";
import { mmss, span } from "../format.js";
import { on, state } from "../state.js";

const WORDS = { running: "Running", paused: "Paused", stopped: "Stopped" };
const MODES = {
  paper: ["PAPER", "Paper", "Simulated money, live prices"],
  shadow: ["SHADOW", "Shadow", "Live prices, recorded decisions, no orders sent"],
  canary: ["$100 CANARY", "CANARY", "Real money, small and capped"],
  live: ["LIVE", "LIVE", "Real money"],
};
export const real = (mode) => mode === "canary" || mode === "live";

export const modeBand = (mode) => { const [name, , text] = MODES[mode] ?? MODES.paper; return [h("b", {}, name), text]; };
/** Repeated at the top of every money dialog: on a phone the dialog covers the header. */
export const band = () => h("p.band", {}, ...modeBand(state.engine?.mode));

export function header({ band: bandEl, engine, loops, buttons, more, notice }) {
  const word = h("b"), sub = h("span.dim");
  engine.append(word, sub);
  const say = (...kids) => { notice.replaceChildren(...kids); notice.hidden = !kids.length; };

  const act = (verb, label, cls, after) => h(`button.${cls}`, { type: "button", onclick: async (e) => {
    const b = e.currentTarget;
    b.disabled = true;
    try { after(await control(verb)); } catch (err) { say(err.message); }
    b.disabled = false;
  } }, label);
  const stop = act("halt", "Stop trading", "stop", (r) => {
    const left = r.not_cancelled;
    say(h("b", {}, "Trading is stopped."), ` ${r.cancelled} open order${r.cancelled === 1 ? "" : "s"} cancelled.`,
      left.length ? h("b", {}, ` ${left.length} could not be cancelled (${left[0].reason}); still trying.`) : "",
      " Automatic exits are off until you resume.");
  });
  const pause = act("pause", "Pause new trades", "quiet", () => say("New trades are paused. Automatic exits keep running."));
  const scan = act("scan", "Scan now", "quiet", () => say("Scanning now. The last-scan funnel on the Desk updates when it finishes."));
  const resume = h("button.primary", { type: "button", onclick: () => (real(state.engine.mode) && state.engine.state === "stopped" ? askPassword() : doResume().catch((err) => say(err.message))) }, "Resume trading");
  buttons.append(resume, stop);
  more.append(pause, scan);

  async function doResume(password) {
    resume.disabled = true;
    try { await control("resume", password == null ? undefined : { password }); say(); closeSheet(); } finally { resume.disabled = false; }
  }
  function askPassword() {
    const pw = h("input", { id: "resume-pw", type: "password", required: true, autocomplete: "current-password" }), error = h("p.error", { role: "alert" });
    sheet(h("form", { onsubmit: async (e) => {
      e.preventDefault();
      try { await doResume(pw.value); } catch (err) { error.textContent = err.message; }
    } }, band(), h("h2", {}, `Resume ${state.engine.mode} trading?`),
      h("p", {}, "The bot will open new trades with real money and run automatic exits again."),
      h("label", { for: "resume-pw" }, "Dashboard password"), pw, error,
      h("div.actions", {}, h("button.primary", { type: "submit" }, "Resume trading"), h("button.quiet", { type: "button", onclick: closeSheet }, "Stay stopped"))));
  }

  const draw = () => {
    const e = state.engine;
    if (!e) return;
    document.documentElement.dataset.mode = e.mode;
    bandEl.replaceChildren(...modeBand(e.mode));
    document.title = `${(MODES[e.mode] ?? MODES.paper)[1]}${state.inbox?.length ? ` (${state.inbox.length})` : ""} · Polybot`;
    engine.dataset.state = e.state;
    word.textContent = WORDS[e.state] ?? e.state;
    sub.textContent = e.state === "running"
      ? (e.scan_running ? "scanning now" : e.next_scan_at ? `next scan ${mmss(e.next_scan_at - now())}` : "")
      : [e.reason, e.resumes_at && `resumes in ${span(e.resumes_at - now())}`].filter(Boolean).join("; ");
    pause.hidden = e.state !== "running";
    resume.hidden = e.state === "running";
    stop.hidden = e.state === "stopped";
    scan.hidden = !e.attached || e.state === "stopped";
    // A late loop is named, never hidden behind a pulse: "Exit checks last ran 6m ago".
    const late = e.loops.filter((l) => l.ok_at && now() - l.ok_at > l.every * 3);
    const flag = !e.attached ? "The trading engine is not running, so nothing is traded."
      : late.map((l) => `${l.label} last ran ${span(now() - l.ok_at)} ago`).join(", ");
    loops.className = flag ? "flag" : "dim";
    loops.textContent = flag || (e.loops.some((l) => !l.ok_at) ? "Waiting for the first checks" : "All checks on time");
  };
  on("engine", draw);
  on("inbox", draw);
  setInterval(draw, 1000);
}
