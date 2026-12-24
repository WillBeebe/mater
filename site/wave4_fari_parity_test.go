package main

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/WillBeebe/mater/effect"
	"github.com/WillBeebe/mater/site/internal/farisite"
)

func TestWave4SiteChunkBoundaryAndUTF8(t *testing.T) {
	// 1. Private path/IP spanning exact 4096-byte UTF-8 chunk boundary.
	crossUTF8 := strings.Repeat("é", 2045) + "/Users/alice/secret"
	if got, err := findPrivateMatch(crossUTF8); err != nil || got != "/Users/" {
		t.Fatalf("cross-boundary UTF-8 private path: got=%q err=%v", got, err)
	}
	crossIP := strings.Repeat("a", 4092) + " 192.168.1.42 ok"
	if got, err := findPrivateMatch(crossIP); err != nil || got != "192.168.1.42" {
		t.Fatalf("cross-boundary private IP: got=%q err=%v", got, err)
	}
	cleanLong := strings.Repeat("café 日本語 172.32.0.1 version 2.10.0 ", 400)
	if got, err := findPrivateMatch(cleanLong); err != nil || got != "" {
		t.Fatalf("clean multi-byte UTF-8 flagged: got=%q err=%v", got, err)
	}
	if _, err := findPrivateMatch("\xff/Users/x"); err == nil {
		t.Fatal("invalid UTF-8 did not fail closed in findPrivateMatch")
	}
	// Regression #291 Defect 2: chunk boundary offsets 4032 and 4088 must preserve \b semantics.
	if got, err := findPrivateMatch(strings.Repeat("a", 4032) + "10.0.0.1" + strings.Repeat(" ", 100)); err != nil || got != "" {
		t.Fatalf("offset 4032 word-preceded IP false positive: got=%q err=%v", got, err)
	}
	if got, err := findPrivateMatch(strings.Repeat(" ", 4088) + "10.0.0.1abc"); err != nil || got != "10.0.0" {
		t.Fatalf("offset 4088 boundary IP suffix mismatch: got=%q want=%q err=%v", got, "10.0.0", err)
	}
	if got, err := findPrivateMatch(strings.Repeat(" ", 4090) + "10.0.0abc"); err != nil || got != "" {
		t.Fatalf("offset 4090 3-octet boundary false positive: got=%q err=%v", got, err)
	}

	// 2. siteURL cap=2048 accepted (incl. 2048B lacking '/', which normalizes to 2049B), cap+1=2049 rejected.
	url2048 := "https://example.com/" + strings.Repeat("a", 2048-len("https://example.com/"))
	if norm, err := siteURL(url2048); err != nil || norm != url2048+"/" && norm != url2048 {
		t.Fatalf("siteURL len=2048 failed: norm_len=%d err=%v", len(norm), err)
	}
	url2048NoSlash := "https://example.com/" + strings.Repeat("b", 2048-len("https://example.com/"))
	norm2049, err := siteURL(url2048NoSlash)
	if err != nil || len(norm2049) != 2049 {
		t.Fatalf("siteURL 2048 without trailing slash: norm_len=%d err=%v", len(norm2049), err)
	}
	if links, err := farisite.TryRenderSiteLinks(norm2049, "index.html"); err != nil || !strings.Contains(links, norm2049) {
		t.Fatalf("TryRenderSiteLinks(2049B base) failed: err=%v", err)
	}
	if rob, err := farisite.TryRenderRobotsTxt(norm2049); err != nil || !strings.Contains(rob, norm2049) {
		t.Fatalf("TryRenderRobotsTxt(2049B base) failed: err=%v", err)
	}
	if sm, err := farisite.TryRenderSitemapXml(norm2049); err != nil || !strings.Contains(sm, norm2049) {
		t.Fatalf("TryRenderSitemapXml(2049B base) failed: err=%v", err)
	}
	if _, err := siteURL(url2048 + "b"); err == nil {
		t.Fatal("siteURL len=2049 accepted; want fail-closed error")
	}

	// 3. checkPage non-ASCII IDs, cap=512 accepted, cap+1=513 fails closed (overflow).
	var b512 strings.Builder
	b512.WriteString(linksPlaceholder + "\n")
	b512.WriteString(`<p id="café-日本語">ok</p>`)
	for i := 1; i < 512; i++ {
		fmt.Fprintf(&b512, `<p id="id-%d">x</p>`, i)
	}
	ids, err := checkPage("p.html", b512.String())
	if err != nil || !ids["café-日本語"] || len(ids) != 512 {
		t.Fatalf("checkPage cap=512 failed: len=%d utf8_ok=%v err=%v", len(ids), ids["café-日本語"], err)
	}
	if _, err := checkPage("p.html", b512.String()+`<p id="id-513">overflow</p>`); err == nil {
		t.Fatal("checkPage cap+1=513 succeeded; want overflow error")
	}
	if _, err := checkPage("p.html", linksPlaceholder+"\n"+`<p id="café-日本語">a</p><p id="café-日本語">b</p>`); err == nil {
		t.Fatal("checkPage accepted duplicate non-ASCII id")
	}

	// 4. checkCSS multi-chunk (>8192 B) valid vs chunk-2 @import rejection.
	longValidFonts := strings.Repeat("/* café comment */\n", 500) + `@font-face { src: url("fonts/ibm-plex-mono-400.woff2"); }` + "\n"
	if err := checkCSS("fonts.css", longValidFonts); err != nil {
		t.Fatalf("multi-chunk valid fonts.css rejected: %v", err)
	}
	if err := checkCSS("fonts.css", longValidFonts+`@import "evil.css";`+"\n"); err == nil {
		t.Fatal("chunk-2 @import was accepted")
	}
	if err := checkCSS(strings.Repeat("x", 129)+".css", ""); err == nil {
		t.Fatal("sheetHeader failed open on >128B stylesheet name")
	}

	// 5. #163 Compiler fix item_size boundaries: 256B id & 512B ref accepted, 257B id & 513B ref fail closed.
	id256 := strings.Repeat("i", 256)
	if ids, err := checkPage("p.html", linksPlaceholder+"\n"+`<p id="`+id256+`">ok</p>`); err != nil || !ids[id256] {
		t.Fatalf("checkPage 256B id rejected: err=%v", err)
	}
	if _, err := checkPage("p.html", linksPlaceholder+"\n"+`<p id="`+id256+`x">bad</p>`); err == nil {
		t.Fatal("checkPage 257B id accepted; want item_size fail-closed")
	}
	ext512 := "https://example.com/" + strings.Repeat("a", 512-len("https://example.com/"))
	localFiles := map[string][]byte{"p.html": nil}
	pageIDs := map[string]map[string]bool{"p.html": {id256: true}}
	if err := checkLinks("p.html", linksPlaceholder+"\n"+`<a href="`+ext512+`">ok</a>`, localFiles, pageIDs); err != nil {
		t.Fatalf("checkLinks 512B href rejected: %v", err)
	}
	if err := checkLinks("p.html", linksPlaceholder+"\n"+`<a href="`+ext512+`x">bad</a>`, localFiles, pageIDs); err == nil {
		t.Fatal("checkLinks 513B href accepted; want item_size fail-closed")
	}
}

func TestWave4HomeDemoJSParity(t *testing.T) {
	homeJS, err := os.ReadFile("home.js")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(homeJS), "/* BEGIN faric app -experimental-app -profile js -global __materHomeDemo home_demo.fari */") ||
		!strings.Contains(string(homeJS), "/* END faric app */") {
		t.Fatal("home.js missing faric app markers")
	}
	gjs, err := exec.LookPath("gjs")
	if err != nil {
		t.Skip("gjs not installed")
	}
	script := `
var window = globalThis;
globalThis.mater = { all: () => [], choose: () => {} };
var document = {
  getElementById: () => ({ textContent: "", checked: false, addEventListener: () => {}, content: { cloneNode: () => ({ querySelector: () => ({}) }) } }),
  querySelector: () => ({ getAttribute: () => "" }),
  querySelectorAll: () => [],
};
` + string(homeJS) + `
const D = globalThis.__materHomeDemo;
function assert(c, m) { if (!c) throw new Error(m); }
const expectedAnswers = {
  "applied|false|false": "applied",
  "applied|false|true": "applied",
  "applied|true|false": "applied",
  "applied|true|true": "applied",
  "rejected|false|false": "rejected",
  "rejected|false|true": "rejected",
  "rejected|true|false": "rejected",
  "rejected|true|true": "rejected",
  "pending|false|false": "observe",
  "pending|false|true": "observe",
  "pending|true|false": "observe",
  "pending|true|true": "observe",
  "absent|false|false": "absent-hold",
  "absent|false|true": "absent-hold",
  "absent|true|false": "absent-retry",
  "absent|true|true": "absent-retry",
  "uncertain|false|false": "uncertain-shut",
  "uncertain|false|true": "uncertain-shut",
  "uncertain|true|false": "uncertain-twice",
  "uncertain|true|true": "uncertain-retry",
};
for (const kind of ["applied", "rejected", "pending", "absent", "uncertain"]) {
  for (const same of [false, true]) {
    for (const hasNext of [false, true]) {
      const want = expectedAnswers[kind + "|" + same + "|" + hasNext];
      assert(D.recovery_answer_key(kind, same, hasNext) === want, "cell " + kind + "|" + same + "|" + hasNext);
    }
  }
}
let p = D.builds_start("promise");
p = D.builds_arrive(p.state);
assert(D.builds_lane_slice(p.state, "next").length === 3, "promise len 3");
p = D.builds_finish(p.state);
assert(p.state.now[0] === 18n && p.state.done[0] === 17n, "promise finish");
let c = D.calls_call_her(0n);
assert(c.calls === 1n && c.eyes === "awake" && c.repeat_text === "Mom!", "calls 1");
c = D.calls_let_her_look(c.calls);
assert(c.calls === 0n && c.eyes === "asleep" && c.repeat_text === "Shh.", "calls reset");
`
	jsPath := filepath.Join(t.TempDir(), "test.js")
	if err := os.WriteFile(jsPath, []byte(script), 0o600); err != nil {
		t.Fatal(err)
	}
	out, err := exec.Command(gjs, jsPath).CombinedOutput()
	if err != nil {
		t.Fatalf("gjs home_demo parity failed: %v\n%s", err, out)
	}
	_ = effect.Recover(effect.Applied, effect.Replay{})
}

func FuzzWave4PrivateMatchAndSiteURL(f *testing.F) {
	oracleRE := regexp.MustCompile(`(?i)/Users/|/home/|/private/tmp/|/root/|\b(?:10|192\.168|172\.(?:1[6-9]|2\d|3[01]))(?:\.\d{1,3}){2,3}\b`)
	f.Add("see /Users/alice")
	f.Add("ip 10.0.0.1 end")
	f.Add("ip 172.31.255.1 ok")
	f.Add("ip 172.32.0.1 clean")
	f.Add("café 日本語 192.168.1.9")
	f.Add("https://example.com/path")
	f.Fuzz(func(t *testing.T, input string) {
		if !utf8.ValidString(input) {
			return
		}
		got, err := findPrivateMatch(input)
		if err != nil {
			t.Fatalf("findPrivateMatch(%q) unexpected err: %v", input, err)
		}
		want := oracleRE.FindString(input)
		if (got != "") != (want != "") {
			t.Fatalf("findPrivateMatch(%q)=%q, regex oracle=%q", input, got, want)
		}
		if norm, uerr := siteURL(input); uerr == nil && norm != "" {
			if !strings.HasPrefix(norm, "https://") || !strings.HasSuffix(norm, "/") {
				t.Fatalf("siteURL(%q) returned malformed %q", input, norm)
			}
		}
	})
}
