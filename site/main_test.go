package main

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/WillBeebe/mater/effect"
)

func read(t *testing.T, name string) string {
	t.Helper()
	raw, err := os.ReadFile(filepath.FromSlash(name))
	if err != nil {
		t.Fatal(err)
	}
	return string(raw)
}

func TestBuildTwice(t *testing.T) {
	out := filepath.Join(t.TempDir(), "dist")
	for _, args := range [][]string{{"-out", out}, {"-out", out, "-url", "https://example.com"}, {"-out", out}} {
		if err := run(args, os.Stderr); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := os.Stat(filepath.Join(out, "sitemap.xml")); !os.IsNotExist(err) {
		t.Fatal("a site with no address kept its sitemap")
	}
	if err := os.WriteFile(filepath.Join(out, "notes.txt"), []byte("mine"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := run([]string{"-out", out}, os.Stderr); err == nil {
		t.Fatal("built over a file it did not make")
	}
}

func TestAddress(t *testing.T) {
	files, err := render(".", "https://example.com/")
	if err != nil {
		t.Fatal(err)
	}
	for name, want := range map[string]string{
		"index.html":       `<link rel="canonical" href="https://example.com/">`,
		"engineering.html": `<link rel="canonical" href="https://example.com/engineering.html">`,
		"sitemap.xml":      "<loc>https://example.com/agents.md</loc>",
		"robots.txt":       "Sitemap: https://example.com/sitemap.xml",
	} {
		if !strings.Contains(string(files[name]), want) {
			t.Errorf("%s is missing %s", name, want)
		}
	}
	for _, bad := range []string{"http://example.com", "example.com", "https://", "https://example.com/?a=b", `https://example.com/"x`} {
		if _, err := siteURL(bad); err == nil {
			t.Errorf("accepted %q", bad)
		}
	}
}

func TestPageChecksCatchMistakes(t *testing.T) {
	good := linksPlaceholder + "\n<p id=\"a\">ok</p>"
	if _, err := checkPage("p", good); err != nil {
		t.Fatal(err)
	}
	for name, bad := range map[string]string{
		"two ids":       good + `<p id="a">again</p>`,
		"inline style":  good + `<p style="color:red">x</p>`,
		"inline script": good + `<script>1</script>`,
		"other site":    good + `<img src="https://example.com/a.png">`,
		"placeholder":   good + `{{ x }}`,
	} {
		if _, err := checkPage("p", bad); err == nil {
			t.Errorf("%s was accepted", name)
		}
	}
	files := map[string][]byte{"p": nil, "a.css": nil}
	ids := map[string]map[string]bool{"p": {"a": true}}
	for _, bad := range []string{`<a href="./gone.html">`, `<a href="a.css">`, `<a href="#b">`} {
		if err := checkLinks("p", bad, files, ids); err == nil {
			t.Errorf("%s was accepted", bad)
		}
	}
}

// The homepage demo and the engineering grid have to give Mater's own answers.
func TestRecoveryAnswers(t *testing.T) {
	lookups := []effect.Lookup{effect.Applied, effect.Rejected, effect.Pending, effect.ProvenAbsent, effect.Uncertain}
	script, home, page := read(t, "home.js"), read(t, "index.html"), read(t, "engineering.html")

	codes := map[string]string{}
	for _, m := range regexp.MustCompile(`data-answer-view="([^"]+)" data-code="([^"]+)"`).FindAllStringSubmatch(home, -1) {
		codes[m[1]] = m[2]
	}
	rows := regexp.MustCompile(`(applied|rejected|pending|absent|uncertain): \[([^\]]+)\]`).FindAllStringSubmatch(script, -1)
	if len(rows) != len(lookups) {
		t.Fatalf("home.js has %d rows, want %d", len(rows), len(lookups))
	}
	grid := regexp.MustCompile(`data-recovery="(\d+)" data-answer="([^"]+)"`).FindAllStringSubmatch(page, -1)
	if len(grid) != 20 {
		t.Fatalf("the engineering page has %d answers, want 20", len(grid))
	}
	for i, lookup := range lookups {
		keys := strings.Split(strings.ReplaceAll(rows[i][2], `"`, ""), ", ")
		for j, key := range keys {
			want := string(effect.Recover(lookup, effect.Replay{GateCurrent: j >= 2, DurableDeduplication: j%2 == 1}))
			if codes[key] != want {
				t.Errorf("homepage: %s, column %d says %q, Mater says %q", lookup, j, codes[key], want)
			}
			cell := grid[i*4+j]
			if cell[1] != strconv.Itoa(i*4+j+1) || cell[2] != want {
				t.Errorf("engineering: R%02d says %q, Mater says %q", i*4+j+1, cell[2], want)
			}
		}
	}
}

// Every check on the engineering page exists in contracttest, and none is missing.
func TestConformanceNames(t *testing.T) {
	page := read(t, "engineering.html")
	for file, want := range map[string]int{"operations.go": 12, "memory.go": 14, "projections.go": 4} {
		source := read(t, "../contracttest/"+file)
		names := regexp.MustCompile(`"([OMP]\d{2})\b`).FindAllStringSubmatch(source, -1)
		var ids []string
		for _, m := range names {
			ids = append(ids, m[1])
		}
		slices.Sort(ids)
		ids = slices.Compact(ids)
		if len(ids) != want {
			t.Fatalf("%s names %d checks, want %d: %v", file, len(ids), want, ids)
		}
		for _, id := range ids {
			if !strings.Contains(page, "<code>"+id+"</code>") {
				t.Errorf("the engineering page leaves out %s", id)
			}
		}
	}
}

// The example in the README has to build and print what the README says.
func TestReadmeExample(t *testing.T) {
	readme := read(t, "../README.md")
	code := regexp.MustCompile("(?s)```go\n(package main.*?)```").FindStringSubmatch(readme)
	prints := regexp.MustCompile("(?s)It prints:\n\n```text\n(.*?)```").FindStringSubmatch(readme)
	if code == nil || prints == nil {
		t.Fatal("the README has no complete example")
	}
	root, err := filepath.Abs("..")
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	mod := fmt.Sprintf("module example\n\ngo 1.25.0\n\nrequire github.com/WillBeebe/mater v0.1.0\n\nreplace github.com/WillBeebe/mater => %q\n", root)
	for name, text := range map[string]string{"main.go": code[1], "go.mod": mod} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(text), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	cmd := exec.Command("go", "run", ".")
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), "GOWORK=off", "GOPROXY=off")
	got, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("%v\n%s", err, got)
	}
	if string(got) != prints[1] {
		t.Errorf("the example prints\n%s\nand the README says\n%s", got, prints[1])
	}
}

// Links in the README that point into this repository have to lead somewhere.
func TestReadmeLinks(t *testing.T) {
	readme := read(t, "../README.md")
	for _, m := range regexp.MustCompile(`\]\(([^)]+)\)|(?:src|href)="([^"]+)"`).FindAllStringSubmatch(readme, -1) {
		link, _, _ := strings.Cut(m[1]+m[2], "#")
		if link == "" || strings.HasPrefix(link, "https://") {
			continue
		}
		if _, err := os.Stat(filepath.Join("..", filepath.FromSlash(link))); err != nil {
			t.Error(err)
		}
	}
}
