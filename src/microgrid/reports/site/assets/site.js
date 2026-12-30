// Tabs, and the explanations of the marks. Without this file the page shows all its parts one below the other.
"use strict";

const tabs = Array.from(document.querySelectorAll(".tabs a"));
const panelOf = (tab) => document.getElementById(tab.getAttribute("href").slice(1));

function openTab(chosen) {
  for (const tab of tabs) {
    const on = tab === chosen;
    tab.setAttribute("aria-selected", String(on));
    tab.tabIndex = on ? 0 : -1;
    panelOf(tab).hidden = !on;
  }
}

function followAddress() {
  const target = document.getElementById(decodeURIComponent(location.hash.slice(1)));
  if (!target) return;
  const tab = tabs.find((t) => panelOf(t).contains(target));
  if (tab) openTab(tab);
  const closed = target.closest("details");
  if (closed) closed.open = true;
  target.scrollIntoView();
}

if (tabs.length) {
  tabs[0].parentElement.setAttribute("role", "tablist");
  tabs.forEach((tab, i) => {
    const panel = panelOf(tab);
    tab.setAttribute("role", "tab");
    tab.setAttribute("aria-controls", panel.id);
    panel.setAttribute("role", "tabpanel");
    panel.setAttribute("aria-labelledby", tab.id);
    tab.addEventListener("click", (event) => {
      event.preventDefault();
      openTab(tab);
      history.replaceState(null, "", tab.getAttribute("href"));
    });
    tab.addEventListener("keydown", (event) => {
      const to = { ArrowRight: i + 1, ArrowLeft: i - 1 + tabs.length, Home: 0, End: tabs.length - 1 }[event.key];
      if (event.key === " ") tab.click();
      else if (to === undefined) return;
      else {
        const next = tabs[to % tabs.length];
        next.click();
        next.focus();
      }
      event.preventDefault();
    });
  });
  openTab(tabs[0]);
}
addEventListener("hashchange", followAddress);
followAddress();

const tip = document.createElement("div");
tip.id = "tip";
tip.setAttribute("role", "tooltip");
tip.hidden = true;
document.body.append(tip);

let leaving = 0; // the explanation stays for a moment, so that the pointer can move onto it

function explain(mark) {
  clearTimeout(leaving);
  const parts = mark.dataset.tip.split(" ").map((id) => document.getElementById(id)?.textContent);
  if (mark.dataset.why) parts.push("Here: " + mark.dataset.why + ".");
  const words = parts.filter(Boolean).join("\n\n");
  if (!words) return;
  tip.textContent = words;
  tip.hidden = false;
  mark.setAttribute("aria-describedby", "tip");
  const at = mark.getBoundingClientRect();
  const left = Math.min(at.left, document.documentElement.clientWidth - tip.offsetWidth - 8);
  const below = at.bottom + 6;
  const top = below + tip.offsetHeight > innerHeight && at.top > tip.offsetHeight + 6 ? at.top - tip.offsetHeight - 6 : below;
  tip.style.left = Math.max(8, left) + scrollX + "px";
  tip.style.top = top + scrollY + "px";
}

function hideTip() {
  clearTimeout(leaving);
  tip.hidden = true;
}

function hideTipSoon() {
  clearTimeout(leaving);
  leaving = setTimeout(hideTip, 300);
}

tip.addEventListener("mouseenter", () => clearTimeout(leaving));
tip.addEventListener("mouseleave", hideTipSoon);

for (const mark of document.querySelectorAll("[data-tip]")) {
  mark.addEventListener("mouseenter", () => explain(mark));
  mark.addEventListener("focus", () => explain(mark));
  mark.addEventListener("click", () => explain(mark));
  mark.addEventListener("mouseleave", hideTipSoon);
  mark.addEventListener("blur", hideTip);
}
addEventListener("keydown", (event) => event.key === "Escape" && hideTip());
