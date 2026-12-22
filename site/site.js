/* Choices on both pages. A button with data-step="2" shows every part marked
   data-step-view="2", hides the rest, lights any drawing marked
   data-step-mark="2", and notes the choice on data-step-root. Every answer is
   already in the page, so there is nothing to fetch and nothing to store. */
(function () {
  "use strict";

  function all(selector) {
    return Array.prototype.slice.call(document.querySelectorAll(selector));
  }

  function choose(name, value) {
    all("button[data-" + name + "]").forEach(function (button) {
      button.setAttribute("aria-pressed", String(button.getAttribute("data-" + name) === value));
    });
    all("[data-" + name + "-view]").forEach(function (view) {
      /* Some views are parts of a drawing, and those have no .hidden property. */
      view.toggleAttribute("hidden", view.getAttribute("data-" + name + "-view") !== value);
    });
    all("[data-" + name + "-mark]").forEach(function (mark) {
      mark.classList.toggle("on", mark.getAttribute("data-" + name + "-mark") === value);
    });
    all("[data-" + name + "-root]").forEach(function (root) {
      root.setAttribute("data-" + name + "-root", value);
    });
  }

  ["program", "step", "part", "ending", "recovery", "fence", "budget", "checks"].forEach(function (name) {
    all("button[data-" + name + "]").forEach(function (button) {
      button.addEventListener("click", function () {
        choose(name, button.getAttribute("data-" + name));
      });
    });
  });

  window.mater = { all: all, choose: choose };
})();
