/* The homepage demos: a lost reply, builds that keep arriving, and “Mom!”.
   They follow Mater's rules but don't run the library. */
(function () {
  "use strict";
  var all = window.mater.all, choose = window.mater.choose;

  function at(id) { return document.getElementById(id); }
  function say(id, text) { at(id).textContent = text; }

  /* 1. What’s the matter?
     Each row lists the answer for: not allowed to send; not allowed, but they
     spot duplicates; allowed; allowed, and they spot duplicates.
     main_test.go checks every entry against effect.Recover. */
  var ANSWERS = {
    applied: ["applied", "applied", "applied", "applied"],
    rejected: ["rejected", "rejected", "rejected", "rejected"],
    pending: ["observe", "observe", "observe", "observe"],
    absent: ["absent-hold", "absent-hold", "absent-retry", "absent-retry"],
    uncertain: ["uncertain-shut", "uncertain-shut", "uncertain-twice", "uncertain-retry"]
  };
  var found = "uncertain";

  function answer() {
    var column = (at("may-send").checked ? 2 : 0) + (at("spots-duplicates").checked ? 1 : 0);
    var key = ANSWERS[found][column];
    var view = document.querySelector('[data-answer-view="' + key + '"]');
    choose("find", found);
    choose("answer", key);
    choose("plant", view.getAttribute("data-plant"));
    say("answer-code", view.getAttribute("data-code"));
  }

  all("button[data-find]").forEach(function (button) {
    button.addEventListener("click", function () {
      found = button.getAttribute("data-find");
      answer();
    });
  });
  at("may-send").addEventListener("change", answer);
  at("spots-duplicates").addEventListener("change", answer);

  /* 2. Does it still matter?
     latest: only the newest build matters. promise: every build gets finished. */
  var builds;

  function start(rule) {
    var latest = rule === "latest";
    builds = {
      rule: rule,
      newest: 19,
      now: [17],
      next: latest ? [19] : [18, 19],
      done: [],
      drop: latest ? [18] : []
    };
    say("build-says", latest
      ? "It’s reading build 17, but build 19 has already replaced it. Build 18 never needs reading. Try finishing this one."
      : "It promised to read all three, so builds 18 and 19 wait their turn. Try finishing this one.");
    draw();
  }

  function arrive() {
    var build = ++builds.newest;
    if (!builds.now.length) {
      builds.now = [build];
      say("build-says", "Build " + build + " arrived, and nobody was busy. It’s being read.");
    } else if (builds.rule === "latest") {
      say("build-says", "Build " + build + " is the one to read next." +
        (builds.next.length ? " Build " + builds.next[0] + " never needs reading." : "") +
        " Whatever comes of build " + builds.now[0] + " is already out of date.");
      builds.drop = builds.drop.concat(builds.next);
      builds.next = [build];
    } else {
      builds.next.push(build);
      say("build-says", "Build " + build + " waits its turn. Build " + builds.now[0] + " still gets finished.");
    }
    draw();
  }

  function finish() {
    if (!builds.now.length) {
      say("build-says", "There’s nothing to finish. Wait for another build.");
      return;
    }
    var build = builds.now[0];
    var late = builds.rule === "latest" && builds.next.length > 0;
    (late ? builds.drop : builds.done).push(build);
    builds.now = builds.next.splice(0, 1);
    say("build-says", late
      ? "The answer for build " + build + " came too late, so nobody ever sees it. Now it’s reading build " + builds.now[0] + "."
      : "Build " + build + " is finished and written down." + (builds.now.length ? " Now build " + builds.now[0] + "." : ""));
    draw();
  }

  function draw() {
    choose("rule", builds.rule);
    all("[data-lane]").forEach(function (lane) {
      var name = lane.getAttribute("data-lane");
      /* Six fit. Show the front of the queue, and the most recent of the rest. */
      var shown = name === "next" ? builds.next.slice(0, 6) : builds[name].slice(-6);
      all('[data-lane="' + name + '"] .tg').forEach(function (tag) { tag.remove(); });
      shown.forEach(function (build) {
        var tag = at("build-tag").content.cloneNode(true);
        tag.querySelector("text").textContent = build;
        lane.insertBefore(tag, lane.querySelector(".small"));
      });
      lane.querySelector(".small").hidden = shown.length > 0;
    });
  }

  all("button[data-rule]").forEach(function (button) {
    button.addEventListener("click", function () { start(button.getAttribute("data-rule")); });
  });
  at("build-arrives").addEventListener("click", arrive);
  at("build-finish").addEventListener("click", finish);
  at("build-again").addEventListener("click", function () { start(builds.rule); });
  start("promise");

  /* 3. I heard you the first time. */
  var calls = 7;

  function hear(message) {
    say("calls", calls ? new Array(Math.min(calls, 18) + 1).join("Mom! ").trim() : "Shh.");
    say("call-says", message);
    choose("eyes", calls ? "awake" : "asleep");
  }

  at("call-her").addEventListener("click", function () {
    calls += 1;
    hear((calls === 1 ? "One call." : calls + " calls.") + " It will take one look.");
  });
  at("let-her-look").addEventListener("click", function () {
    if (!calls) {
      hear("Nobody’s calling. Go on.");
      return;
    }
    var heard = calls;
    calls = 0;
    hear("You called " + (heard === 1 ? "once" : heard + " times") + ". It took one look and saw everything that was waiting.");
  });
})();
