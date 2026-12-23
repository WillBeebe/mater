// Command site checks and builds Mater's static site. It uses only the Go
// standard library and never touches the network.
//
//	go run .          build into dist/
//	go run . -check   check the pages without writing anything
//	go run . -url https://example.com/
//	go run . -css     write the stylesheets from their .fari sources
//
// Only -css needs Fari's compiler, faric. The stylesheets it writes are checked
// in, so building the site needs nothing but Go.
//
// The site has no address of its own yet. Until -url or MATER_SITE_URL says
// where it lives, the pages leave out the tags that need a full address, and
// there is no sitemap.
package main

import (
	"bytes"
	"cmp"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"unicode/utf8"
)

const linksPlaceholder = "{{SITE_LINKS}}"

var pages = []string{"index.html", "engineering.html"}

// assets are copied to dist/ as they are. A file missing from this list, or on
// this list and missing from the directory, fails the check.
var assets = []string{
	"agents.md",
	"base.css",
	"engineering.css",
	"favicon.ico",
	"favicon.png",
	"favicon.svg",
	"fonts.css",
	"fonts/dela-gothic-one-OFL.txt",
	"fonts/dela-gothic-one.woff2",
	"fonts/ibm-plex-mono-400.woff2",
	"fonts/ibm-plex-mono-500.woff2",
	"fonts/ibm-plex-mono-600.woff2",
	"fonts/ibm-plex-mono-OFL.txt",
	"fonts/instrument-sans-OFL.txt",
	"fonts/instrument-sans.woff2",
	"home.css",
	"home.js",
	"logo.svg",
	"site.js",
}

// sources sit beside the site and are never served.
var sources = []string{
	"base.fari", "engineering.fari", "home.fari",
	"go.mod", "main.go", "main_test.go", "vercel-build.sh", "vercel.json",
}

// sheets are generated from the .fari source of the same name.
var sheets = []string{"base", "engineering", "home"}

var (
	idRE       = regexp.MustCompile(`\sid="([^"]+)"`)
	localRefRE = regexp.MustCompile(`\s(?:href|src)="([^"]+)"`)
	loadsRE    = regexp.MustCompile(`(?i)<(?:script|link|img|iframe|video|audio|source|object|embed)\b[^>]*\b(?:src|href)="https?:`)
	inlineRE   = regexp.MustCompile(`(?i)\sstyle=|<style\b|\son[a-z]+=|<script>`)
	cssURLRE   = regexp.MustCompile(`url\(\s*["']?([^"')]+)`)
	fontFileRE = regexp.MustCompile(`^fonts/[a-z0-9-]+\.woff2$`)
	privateRE  = regexp.MustCompile(`(?i)/Users/|/home/|/private/tmp/|/root/|\b(?:10|192\.168|172\.(?:1[6-9]|2\d|3[01]))(?:\.\d{1,3}){2,3}\b`)
)

func main() {
	if err := run(os.Args[1:], os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, "mater site:", err)
		os.Exit(1)
	}
}

func run(args []string, stdout io.Writer) error {
	flags := flag.NewFlagSet("site", flag.ContinueOnError)
	check := flags.Bool("check", false, "check the pages without writing dist/")
	dir := flags.String("site", ".", "directory that holds the pages")
	out := flags.String("out", "", "where to build (default <site>/dist)")
	address := flags.String("url", os.Getenv("MATER_SITE_URL"), "public address of the site, if it has one")
	css := flags.Bool("css", false, "write the stylesheets from their .fari sources")
	faric := flags.String("faric", cmp.Or(os.Getenv("FARIC"), "faric"), "Fari compiler, for -css")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if *css {
		return writeSheets(*dir, *faric)
	}
	base, err := siteURL(*address)
	if err != nil {
		return err
	}
	files, err := render(*dir, base)
	if err != nil {
		return err
	}
	if *check {
		fmt.Fprintf(stdout, "Checked %d files\n", len(files))
		return nil
	}
	if *out == "" {
		*out = filepath.Join(*dir, "dist")
	}
	if err := write(*out, files); err != nil {
		return err
	}
	fmt.Fprintf(stdout, "Built %s (%d files)\n", *out, len(files))
	return nil
}

// siteURL returns an https address ending in a slash, or "" when there is none.
func siteURL(raw string) (string, error) {
	if raw == "" {
		return "", nil
	}
	u, err := url.Parse(raw)
	if err != nil || u.Scheme != "https" || u.Host == "" || u.RawQuery != "" || u.Fragment != "" || strings.ContainsAny(raw, `"<>`) {
		return "", fmt.Errorf("-url needs a plain https address, got %q", raw)
	}
	return strings.TrimSuffix(raw, "/") + "/", nil
}

// render checks every source file and returns what the site serves, by path.
func render(dir, base string) (map[string][]byte, error) {
	if err := checkListing(dir); err != nil {
		return nil, err
	}
	files := map[string][]byte{}
	for _, name := range slices.Concat(pages, assets) {
		raw, err := os.ReadFile(filepath.Join(dir, filepath.FromSlash(name)))
		if err != nil {
			return nil, err
		}
		if len(raw) == 0 {
			return nil, fmt.Errorf("%s is empty", name)
		}
		files[name] = raw
	}
	for name, raw := range files {
		switch filepath.Ext(name) {
		case ".html", ".css", ".js", ".svg", ".md":
			if !utf8.Valid(raw) {
				return nil, fmt.Errorf("%s is not valid UTF-8", name)
			}
			if found := privateRE.Find(raw); found != nil {
				return nil, fmt.Errorf("%s contains a private path or address: %q", name, found)
			}
		}
		if filepath.Ext(name) == ".css" {
			if err := checkCSS(name, string(raw)); err != nil {
				return nil, err
			}
		}
	}

	ids := map[string]map[string]bool{}
	for _, name := range pages {
		found, err := checkPage(name, string(files[name]))
		if err != nil {
			return nil, err
		}
		ids[name] = found
	}
	for _, name := range pages {
		if err := checkLinks(name, string(files[name]), files, ids); err != nil {
			return nil, err
		}
		files[name] = []byte(strings.Replace(string(files[name]), linksPlaceholder+"\n", siteLinks(base, name), 1))
	}

	files["robots.txt"] = []byte("User-agent: *\nAllow: /\n")
	if base != "" {
		files["robots.txt"] = append(files["robots.txt"], "Sitemap: "+base+"sitemap.xml\n"...)
		files["sitemap.xml"] = []byte(`<?xml version="1.0" encoding="UTF-8"?>
<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">
  <url><loc>` + base + `</loc></url>
  <url><loc>` + base + `engineering.html</loc></url>
  <url><loc>` + base + `agents.md</loc></url>
</urlset>
`)
	}
	return files, nil
}

// siteLinks returns the head tags that need a full address.
func siteLinks(base, page string) string {
	if base == "" {
		return ""
	}
	address := base
	if page != "index.html" {
		address += page
	}
	return `<link rel="canonical" href="` + address + `">
<meta property="og:url" content="` + address + `">
<meta property="og:image" content="` + base + `favicon.png">
`
}

// checkListing makes sure nothing unlisted is lying in the site directory.
func checkListing(dir string) error {
	known := slices.Concat(pages, assets, sources)
	return filepath.WalkDir(dir, func(path string, entry os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		name, err := filepath.Rel(dir, path)
		if err != nil {
			return err
		}
		name = filepath.ToSlash(name)
		if entry.IsDir() {
			if name == "dist" {
				return filepath.SkipDir
			}
			return nil
		}
		if strings.HasPrefix(filepath.Base(name), ".") || slices.Contains(known, name) {
			return nil
		}
		return fmt.Errorf("%s is not listed in main.go", name)
	})
}

func sheetHeader(name string) string {
	return "/* Code generated by faricss. Sources: " + name + ".fari. DO NOT EDIT. */\n"
}

// writeSheets compiles every stylesheet before it replaces any of them.
func writeSheets(dir, faric string) error {
	made := map[string][]byte{}
	for _, name := range sheets {
		cmd := exec.Command(faric, "css", filepath.Join(dir, name+".fari"))
		var stderr bytes.Buffer
		cmd.Stderr = &stderr
		css, err := cmd.Output()
		if err != nil {
			return fmt.Errorf("compile %s.fari: %w: %s", name, err, bytes.TrimSpace(stderr.Bytes()))
		}
		made[name] = append([]byte(sheetHeader(name)), css...)
	}
	for name, css := range made {
		if err := os.WriteFile(filepath.Join(dir, name+".css"), css, 0o644); err != nil {
			return err
		}
	}
	return nil
}

func checkCSS(name, css string) error {
	if sheet := strings.TrimSuffix(name, ".css"); name != "fonts.css" && !strings.HasPrefix(css, sheetHeader(sheet)) {
		return fmt.Errorf("%s was not generated from %s.fari; edit that and run make site-css", name, sheet)
	}
	if strings.Contains(css, "@import") || strings.Contains(css, `\`) {
		return fmt.Errorf("%s uses @import or an escape", name)
	}
	for _, m := range cssURLRE.FindAllStringSubmatch(css, -1) {
		if name != "fonts.css" || !fontFileRE.MatchString(m[1]) || !slices.Contains(assets, m[1]) {
			return fmt.Errorf("%s loads %q, which is not one of the site's fonts", name, m[1])
		}
	}
	return nil
}

func checkPage(name, page string) (map[string]bool, error) {
	if strings.Count(page, linksPlaceholder+"\n") != 1 || strings.Count(page, "{{") != 1 {
		return nil, fmt.Errorf("%s needs exactly one %s line and no other placeholder", name, linksPlaceholder)
	}
	if m := inlineRE.FindString(page); m != "" {
		return nil, fmt.Errorf("%s has an inline style or script: %q", name, m)
	}
	if m := loadsRE.FindString(page); m != "" {
		return nil, fmt.Errorf("%s loads something from another site: %q", name, m)
	}
	ids := map[string]bool{}
	for _, m := range idRE.FindAllStringSubmatch(page, -1) {
		if ids[m[1]] {
			return nil, fmt.Errorf("%s uses id %q twice", name, m[1])
		}
		ids[m[1]] = true
	}
	return ids, nil
}

// checkLinks makes sure every link inside the site leads somewhere.
func checkLinks(name, page string, files map[string][]byte, ids map[string]map[string]bool) error {
	for _, m := range localRefRE.FindAllStringSubmatch(page, -1) {
		ref := m[1]
		if strings.HasPrefix(ref, "https://") {
			continue
		}
		path, anchor, _ := strings.Cut(ref, "#")
		target := name
		if path != "" {
			var ok bool
			if target, ok = strings.CutPrefix(path, "./"); !ok {
				return fmt.Errorf("%s links to %q; start local links with ./", name, ref)
			}
			if _, ok := files[target]; !ok {
				return fmt.Errorf("%s links to %q, which the site does not serve", name, ref)
			}
		}
		if anchor != "" && !ids[target][anchor] {
			return fmt.Errorf("%s links to %q, but there is no such part", name, ref)
		}
	}
	return nil
}

// write replaces the contents of a build directory. It refuses a directory
// that holds anything it would not have put there itself.
func write(out string, files map[string][]byte) error {
	err := filepath.WalkDir(out, func(path string, entry os.DirEntry, err error) error {
		if errors.Is(err, os.ErrNotExist) && path == out {
			return filepath.SkipAll
		}
		if err != nil || entry.IsDir() {
			return err
		}
		name, err := filepath.Rel(out, path)
		if err != nil {
			return err
		}
		if _, ok := files[filepath.ToSlash(name)]; !ok && name != "sitemap.xml" {
			return fmt.Errorf("%s holds %s, which this build did not make; use an empty directory", out, name)
		}
		return nil
	})
	if err != nil {
		return err
	}
	if _, ok := files["sitemap.xml"]; !ok {
		if err := os.Remove(filepath.Join(out, "sitemap.xml")); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	for name, raw := range files {
		path := filepath.Join(out, filepath.FromSlash(name))
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			return err
		}
		if err := os.WriteFile(path, raw, 0o644); err != nil {
			return err
		}
	}
	return nil
}
