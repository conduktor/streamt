// Every example is rendered at build time from a saved CLI report.
const menu = document.querySelector("#menu");
function closeMenu() {
  menu.setAttribute("aria-expanded", "false");
}
menu.addEventListener("click", () => {
  menu.setAttribute("aria-expanded", String(menu.getAttribute("aria-expanded") !== "true"));
});
document.querySelector("#navigation").addEventListener("click", closeMenu);
document.addEventListener("keydown", (event) => {
  if (event.key === "Escape" && menu.getAttribute("aria-expanded") === "true") {
    closeMenu();
    menu.focus();
  }
});

const statusLine = document.querySelector("#feedback");
const toggles = [...document.querySelectorAll("[data-scenario]")];
function changeCase(scenario, announce = true) {
  for (const button of toggles) {
    const active = button.dataset.scenario === scenario;
    const panel = document.getElementById(button.dataset.scenario);
    button.setAttribute("aria-pressed", String(active));
    panel.hidden = !active;
    if (active && announce) {
      statusLine.textContent = panel.querySelector(".teams").textContent.trim() + ". " +
        panel.querySelector(".verdict").textContent;
    }
  }
}
if (toggles.length) {
  changeCase("filter", false);
  document.documentElement.classList.add("ready");
  toggles.forEach((button) => button.addEventListener("click", () => changeCase(button.dataset.scenario)));
}
for (const button of document.querySelectorAll("[data-copy]")) {
  button.addEventListener("click", async () => {
    try {
      await navigator.clipboard.writeText(button.dataset.copy);
      button.classList.add("copied");
      statusLine.textContent = "Copied to clipboard.";
      window.setTimeout(() => button.classList.remove("copied"), 1800);
    } catch {
      const selection = window.getSelection();
      selection.selectAllChildren(button.previousElementSibling);
      statusLine.textContent = "Text selected. Use your device's copy command.";
    }
  });
}

const builder = document.querySelector(".builder");
if (builder) {
  const code = document.getElementById("yaml");
  const sample = code.textContent;
  const request = document.querySelector(".request");
  const fields = [...builder.querySelectorAll("input, select")];
  const hint = document.getElementById("hint");
  const help = hint.textContent;
  const link = document.getElementById("download");
  const errors = {
    topic: "Use 1–249 letters, digits, periods, underscores or hyphens. A single or double period is reserved.",
    service: "Start with a letter. Use up to 63 letters, digits or underscores. The name input_events is reserved.",
    field: "Start with a letter. Use up to 63 letters, digits or underscores.",
    owner: "Start with a letter. Use up to 64 letters, digits, periods, underscores or hyphens."
  };
  function renderProject() {
    const invalid = fields.find(field => !field.validity.valid);
    for (const field of fields) field.setAttribute("aria-invalid", String(!field.validity.valid));
    request.hidden = Boolean(invalid);
    if (invalid) {
      hint.textContent = errors[invalid.id] || errors.owner;
      code.textContent = "Complete the highlighted fields to preview your project.";
      link.removeAttribute("href");
      link.setAttribute("aria-disabled", "true");
      return;
    }
    // A single pass prevents values containing another placeholder from being rewritten.
    const values = Object.fromEntries(fields.map(field => [field.id, field.value]));
    const names = {
      '"risk.decisions.v1"': values.topic, '"risk-team"': values.producer,
      '"case_router"': values.service, '"operations-team"': values.consumer,
      '"reason_code"': values.field, 'STRING': values.type
    };
    const text = sample.replace(/"risk\.decisions\.v1"|"risk-team"|"case_router"|"operations-team"|"reason_code"|STRING/g,
      key => key === "STRING" ? names[key] : JSON.stringify(names[key]));
    const note = `${values.consumer} — ${values.producer} is reviewing a change to ${values.topic}. ` +
      `Does ${values.service} still require ${values.field} (${values.type})? ` +
      "Please add one synthetic event your service must keep receiving and the result you expect. " +
      "Which other service would be affected if that event stopped arriving?";
    document.getElementById("request-text").textContent = note;
    request.querySelector("button").dataset.copy = note;
    code.textContent = text;
    hint.textContent = help;
    link.removeAttribute("aria-disabled");
    link.href = "data:text/yaml;charset=utf-8," + encodeURIComponent(text);
  }
  builder.addEventListener("input", renderProject);
  renderProject();
}
