import * as api from "./api.js";
import { header } from "./components/header.js";
import { inbox } from "./components/inbox.js";
import { on } from "./state.js";
import { connect, disconnect } from "./stream.js";
import { decisions, inspect } from "./views/decisions.js";
import { desk } from "./views/desk.js";
import { applyTheme, system } from "./views/system.js";
import { wallet } from "./views/wallet.js";

const $ = (s) => document.querySelector(s);
const build = $("meta[name=build]").content;
const views = { desk, decisions, wallet, system };
const clockTime = (ms) => new Date(ms).toLocaleTimeString([], { hour: "2-digit", minute: "2-digit" });
applyTheme();

let wanted = null; // an inbox card asked for by a link (Telegram) before the inbox arrived
function focusCard(id) {
  const card = document.getElementById(`inbox-${id}`);
  if (!card) return false;
  history.replaceState(null, "", "#/desk");
  card.focus();
  card.scrollIntoView({ block: "nearest" });
  return true;
}

function route() {
  const [, tab = "desk", id] = location.hash.match(/^#\/(\w+)(?:\/([\w-]+))?/) ?? [];
  const name = tab in views ? tab : "desk";
  for (const v in views) {
    $(`#${v}`).hidden = v !== name;
    const link = $(`nav a[href="#/${v}"]`);
    if (v === name) link.setAttribute("aria-current", "page");
    else link.removeAttribute("aria-current");
  }
  if (name === "system") window.scrollTo(0, 0);
  $("#inbox").classList.toggle("compact", name !== "desk"); // one line per card off the Desk, on phones
  if (tab === "inbox" && id) wanted = focusCard(id) ? null : id;
  if (name === "decisions" && id) inspect(id);
}

let started = false;
function start() {
  $("#login").hidden = true;
  $("#app").hidden = false;
  if (!started) {
    started = true;
    header({ band: $("#band"), engine: $("#engine"), loops: $("#loops"), buttons: $("#controls"), more: $("#more"), notice: $("#notice") });
    inbox($("#inbox"));
    for (const v in views) views[v]($(`#${v}`));
    on("inbox", () => { if (wanted && focusCard(wanted)) wanted = null; });
    on("link", ({ live, at }) => {
      $("#stale").hidden = live;
      $("#stale").textContent = at ? `Not live. Reconnecting; figures are from ${clockTime(at)}.` : "Connecting…";
    });
    on("clock", (c) => {
      $("#update").hidden = c.build === build;
      $("#partial").hidden = !c.failed.length;
      $("#partial").textContent = `Not updating: ${c.failed.join(", ")}. Everything else is live.`;
    });
    addEventListener("hashchange", route);
  }
  connect();
  route();
}

api.whenSignedOut(() => {
  disconnect();
  if (started) { location.reload(); return; }
  document.querySelectorAll("dialog[open]").forEach((d) => d.close()); // an open modal would sit on top of the sign-in form
  $("#app").hidden = true;
  $("#login").hidden = false;
  $("#password").focus();
});

$("#login").addEventListener("submit", async (e) => {
  e.preventDefault();
  const form = e.currentTarget, button = form.querySelector("button");
  button.disabled = true;
  $("#login-error").textContent = "";
  try {
    await api.login(form.username.value.trim(), form.password.value);
    form.password.value = "";
    start();
  } catch (err) {
    $("#login-error").textContent = err.message;
  }
  button.disabled = false;
});

function showLogin() {
  $("#login").hidden = false;
  $("#username").focus();
}
api.session().then((s) => s.signed_in ? api.me().then(start) : showLogin()).catch(showLogin);
