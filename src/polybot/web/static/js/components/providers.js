import * as api from "../api.js";
import { h } from "../dom.js";

const NAMES = {
  oauth: { codex_oauth: "OpenAI Codex (ChatGPT Plan)", antigravity_oauth: "Google Antigravity (Google AI Plan)", claude_oauth: "Claude Code (Claude Plan)" },
  api_key: { openai_compat: "OpenAI-compatible", anthropic: "Anthropic", gemini: "Gemini" },
};
const BUSY = ["installing", "starting", "awaiting_browser", "awaiting_code", "finishing"];
/** The ensemble roles. The secondary slot is also the fallback when the panel is off. */
const ROLES = {
  primary: ["Primary — Blind Forecaster", "Enable forecasting"],
  fallback: ["Secondary — Rule Lawyer & Skeptic", "Use as the second panel member, and as the fallback if the primary fails"],
  tertiary: ["Tertiary — Disagreement Supervisor", "Use as the third panel member"],
};
const PHASE = {
  installing: "Installing the official CLI…", starting: "Starting sign-in…",
  finishing: "Verifying sign-in…", awaiting_browser: "Waiting for approval", awaiting_code: "Waiting for code",
};
const option = (value, name = value) => h("option", { value }, name);
const button = (label, click) => h("button.quiet", { type: "button", onclick: click }, label);
const field = (name, control) => h("div.field", {}, h("label", { for: control.id }, name), control);

export function providers(root, data, confirm) {
  const status = {}, refresh = [], error = h("p.error", { role: "alert" });
  let timer, checking = false;
  function update(incoming) {
    Object.assign(status, incoming);
    for (const draw of refresh) draw();
    clearTimeout(timer);
    if (Object.values(status).some((s) => BUSY.includes(s.state))) timer = setTimeout(poll, 1600);
  }
  async function poll() {
    if (checking) return;
    checking = true;
    try {
      update(await api.oauthStatus());
      error.textContent = "";
    } catch (err) {
      error.textContent = err.message;
      if (!root.closest("[hidden]")) timer = setTimeout(poll, 5000);
    } finally { checking = false; }
  }

  function editor(slot) {
    const primary = slot === "primary", [title, use] = ROLES[slot];
    let saved = data.providers[slot];
    const fresh = primary && !saved.saved && !saved.api_key.configured && saved.auth_mode === "api_key"
      && !saved.allow_local && saved.model === "gpt-4o-mini" && saved.enabled;
    let mode = fresh ? "oauth" : saved.auth_mode;
    const enabled = h("input", { type: "checkbox", id: `${slot}-enabled`, checked: saved.enabled });
    const tabs = h("div.tabs", { role: "group", "aria-label": `${title} authentication` });
    const provider = h("select", { id: `${slot}-provider` });
    const model = h("select", { id: `${slot}-model` });
    const custom = h("input.mono", { id: `${slot}-custom-model`, maxlength: 160, autocomplete: "off", spellcheck: "false" });
    const customField = field("Custom model ID", custom);
    const effort = h("select", { id: `${slot}-effort` }, ["low", "medium", "high", "xhigh", "max"].map((v) => option(v)));
    const effortField = field("Reasoning Effort", effort);
    const base = h("input.mono", { id: `${slot}-url`, type: "url", autocomplete: "off", spellcheck: "false" });
    const local = h("input", { id: `${slot}-local`, type: "checkbox" });
    const urlField = h("div", {}, field("Base URL", base),
      h("label.check", {}, local, "Allow a local or LAN address"),
      h("p.dim.hint", {}, "Changing this URL requires a new key or clearing the saved key."));
    const key = h("input.mono", { id: `${slot}-key`, type: "password", autocomplete: "new-password", maxlength: 8192 });
    const clear = h("input", { id: `${slot}-clear`, type: "checkbox" });
    const clearField = h("label.check", {}, clear, "Clear saved API key");
    const apiFields = h("div", {}, urlField, field("API Key", key), clearField);
    const pill = h("span.connection", { role: "status" });
    const login = h("div.login-flow");
    const oauthFields = h("div", {}, login);
    const message = h("p.dim.hint", { role: "status" }), problem = h("p.error", { role: "alert" });
    const save = h("button.primary", { type: "submit" }, "Save & Activate");
    const test = button("Test AI", async () => {
      test.disabled = true;
      message.textContent = "Testing the saved model…";
      problem.textContent = "";
      try {
        const result = await api.testAI(slot);
        message.textContent = `${result.model} · ${result.latency_ms} ms · ${(result.probability_yes * 100).toFixed(1)}% heads on a fair coin test.`;
      } catch (err) { problem.textContent = err.message; message.textContent = ""; }
      finally { test.disabled = false; }
    });
    const form = h("form.provider", { id: `${slot}-ai`, "aria-label": title },
      h("div.provider-head", {}, h("h3", {}, title), pill),
      h("label.check", {}, enabled, use),
      tabs, field("Provider", provider), oauthFields, apiFields,
      h("div.model-row", {}, field("Model", model), effortField), customField,
      h("div.actions", {}, save, test), problem, message);

    function dirty() {
      changed = true;
      test.disabled = true;
      message.textContent = "Save changes before testing.";
      problem.textContent = "";
    }
    function showCustom() {
      customField.hidden = model.value !== "custom";
      custom.required = !customField.hidden;
    }
    let previousState = "", changed = false;
    function changeProvider() {
      const id = provider.value, match = saved.provider === id, oauth = mode === "oauth";
      const choices = status[id]?.models ?? data.models[id];
      const selected = match ? saved.model : choices[0];
      model.replaceChildren(...choices.map((v) => option(v)), option("custom", "Custom model…"));
      model.value = choices.includes(selected) ? selected : "custom";
      custom.value = model.value === "custom" ? selected : "";
      showCustom();
      effort.value = match ? saved.effort || "high" : "high";
      apiFields.hidden = oauth;
      oauthFields.hidden = effortField.hidden = !oauth;
      urlField.hidden = id !== "openai_compat";
      base.disabled = urlField.hidden;
      base.value = match ? saved.base_url : "https://api.openai.com/v1";
      local.checked = match && saved.allow_local;
      key.value = "";
      key.placeholder = match && saved.api_key.configured ? saved.api_key.masked ?? "Saved. Leave empty to keep it." : "Enter API key";
      clearField.hidden = !(match && saved.api_key.configured);
      clear.checked = key.disabled = false;
      previousState = "";
      test.disabled = changed || !match || !saved.enabled || !saved.configured;
      drawStatus();
    }
    function changeMode(next) {
      mode = next;
      for (const b of tabs.children) b.setAttribute("aria-pressed", String(b.dataset.mode === mode));
      provider.replaceChildren(...Object.entries(NAMES[mode]).map(([v, name]) => option(v, name)));
      if (saved.auth_mode === mode) provider.value = saved.provider;
      changeProvider();
    }
    for (const [name, label] of [["oauth", "Plan OAuth"], ["api_key", "API Key"]]) {
      const b = button(label, () => {
        if (mode !== name) { changeMode(name); dirty(); }
      });
      b.dataset.mode = name;
      tabs.append(b);
    }
    provider.addEventListener("change", changeProvider);
    model.addEventListener("change", showCustom);
    clear.addEventListener("change", () => { key.disabled = clear.checked; if (clear.checked) key.value = ""; });
    form.addEventListener("input", (event) => { if (!login.contains(event.target)) dirty(); });
    enabled.addEventListener("change", () => { save.textContent = enabled.checked ? "Save & Activate" : "Save settings"; });
    enabled.dispatchEvent(new Event("change"));

    function oauth(action, value = "") {
      const id = provider.value;
      const details = id === "codex_oauth" ? { token: value } : { code_or_url: value };
      problem.textContent = "";
      confirm(action === "logout" ? "Sign out of this plan?" : "Confirm plan sign-in", problem, async (password) => {
        const result = await api.oauth(id, action, { password, ...details });
        update({ [id]: result });
      });
    }
    function drawStatus() {
      const id = provider.value, current = status[id];
      if (mode !== "oauth") {
        const configured = saved.provider === id && (saved.api_key.configured || saved.configured);
        pill.textContent = configured ? "Configured" : "No key saved";
        pill.dataset.ok = String(configured);
        login.replaceChildren();
        return;
      }
      const phase = current?.state;
      pill.dataset.ok = String(!!current?.signed_in);
      pill.textContent = PHASE[phase] ?? (!current ? "Checking…" : current.signed_in ? "Signed in" : current.installed ? "Installed · Not signed in" : "Not installed");
      if (!current) { login.replaceChildren(); return; }
      for (const v of current.models) {
        if (![...model.options].some((o) => o.value === v)) model.insertBefore(option(v), model.lastChild);
      }
      const identity = JSON.stringify([id, phase, current.auth_url, current.user_code, current.error]);
      if (identity === previousState) return;
      previousState = identity;
      login.replaceChildren();
      if (phase === "error") login.append(h("p.error", { role: "alert" }, current.error));
      const busy = BUSY.includes(phase);
      if (!busy && !current.signed_in) {
        login.append(button("Connect with OAuth", () => oauth("start")));
        if (!current.installed) login.append(h("p.dim.hint", {}, "Installs the official CLI on this server."));
      }
      if (current.auth_url) {
        login.append(h("p.dim", {}, current.instructions),
          h("a.button", { href: current.auth_url, target: "_blank", rel: "noopener noreferrer" }, "Open Sign-in Page ↗"));
      }
      if (current.user_code) {
        const code = h("input.mono", { id: `${slot}-device`, readonly: true, value: current.user_code });
        const copy = button("Copy code", async () => {
          try { await navigator.clipboard.writeText(code.value); copy.textContent = "Copied"; }
          catch { code.select(); copy.textContent = "Select and copy"; }
        });
        login.append(h("div.code-row", {}, field("Device Code", code), copy));
      }
      if (current.needs_code_input || !current.signed_in && id !== "antigravity_oauth" && !["installing", "finishing", "starting"].includes(phase)) {
        const token = h("input.mono", { id: `${slot}-token`, type: "password", autocomplete: "off", maxlength: 16384 });
        const submit = button("Complete Sign-in", () => {
          if (!token.value.trim()) { token.focus(); return; }
          oauth("complete", token.value.trim());
          token.value = "";
        });
        token.addEventListener("keydown", (event) => {
          if (event.key === "Enter") { event.preventDefault(); submit.click(); }
        });
        const controls = [field(current.needs_code_input ? "Paste Code / Callback URL / Token" : "Paste token", token), submit];
        if (current.needs_code_input) login.append(...controls);
        else login.append(h("details", {}, h("summary", {}, id === "codex_oauth" ? "Use an access token" : "Use a setup token"), ...controls));
      }
      if (current.signed_in || busy) login.append(button(busy ? "Cancel sign-in" : "Sign Out", () => oauth("logout")));
      if (saved.provider === id && saved.enabled && !changed) {
        test.disabled = !current.signed_in;
        if (current.signed_in && message.textContent.startsWith("Saved.")) message.textContent = "Signed in and active.";
      }
    }

    form.addEventListener("submit", (e) => {
      e.preventDefault();
      const config = {
        enabled: enabled.checked, provider: provider.value, auth_mode: mode,
        model: model.value === "custom" ? custom.value.trim() : model.value,
        effort: mode === "oauth" ? effort.value : null,
      };
      if (config.provider === "openai_compat") {
        config.base_url = base.value.trim();
        config.allow_local = local.checked;
      }
      if (mode === "api_key" && (key.value || clear.checked)) config.api_key = clear.checked ? "" : key.value.trim();
      key.value = "";
      problem.textContent = message.textContent = "";
      confirm("Save AI provider?", problem, async (password) => {
        save.disabled = true;
        try {
          const result = await api.saveSettings({ [slot]: config }, password);
          saved = result.settings.providers[slot];
          changed = false;
          changeProvider();
          message.textContent = !saved.enabled ? "Provider disabled." : test.disabled ? "Saved. Connect this provider to start forecasting." : "Saved and active.";
        } finally { save.disabled = false; }
      });
    });
    refresh.push(drawStatus);
    changeMode(mode);
    return form;
  }
  root.replaceChildren(...Object.keys(ROLES).map(editor), error);
  const enter = () => { if (location.hash === "#/system") poll(); };
  addEventListener("hashchange", enter);
  enter();
}
