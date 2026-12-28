// Command site checks and builds Mater's static site. It uses only the Go
// standard library and never touches the network.
//
//	go run .          build into dist/
//	go run . -check   check the pages without writing dist/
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
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/WillBeebe/mater/site/internal/farisite"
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
	"home_demo.fari", "home_demo.fari.spec",
	"go.mod", "go.sum", "main.go", "main_test.go", "wave4_fari_parity_test.go", "vercel-build.sh", "vercel.json",
	"internal/farisite/site_policy.fari",
	"internal/farisite/site_policy.fari.spec",
	"internal/farisite/site_policy.go",
}

// sheets are generated from the .fari source of the same name.
var sheets = []string{"base", "engineering", "home"}

func nextUTF8Chunk(s string, maxBytes int, delims string) int {
	if len(s) <= maxBytes {
		return len(s)
	}
	for i := maxBytes - 1; i >= maxBytes/2; i-- {
		if strings.IndexByte(delims, s[i]) >= 0 {
			return i + 1
		}
	}
	end := maxBytes
	for end > 0 && !utf8.RuneStart(s[end]) {
		end--
	}
	if end == 0 {
		_, size := utf8.DecodeRuneInString(s)
		return size
	}
	return end
}

func isASCIIWordByte(b byte) bool {
	return (b >= '0' && b <= '9') || (b >= 'A' && b <= 'Z') || (b >= 'a' && b <= 'z') || b == '_'
}

func findPrivateMatch(s string) (string, error) {
	for start := 0; start < len(s); {
		end := min(start+4096, len(s))
		for end < len(s) && end > start && !utf8.RuneStart(s[end]) {
			end--
		}
		prevWord := start > 0 && isASCIIWordByte(s[start-1])
		nextWord := end < len(s) && isASCIIWordByte(s[end])
		if hit, err := farisite.TryFindPrivatePathOrIp(s[start:end], prevWord, nextWord); err != nil || hit != "" {
			return hit, err
		}
		if end >= len(s) {
			break
		}
		for start = max(end-64, start+1); start < len(s) && !utf8.RuneStart(s[start]); start++ {
		}
	}
	return "", nil
}

func scanHTML(page string) (farisite.HtmlScanState, error) {
	st, err := farisite.TryHtmlScanInit()
	for rest := page; err == nil && len(rest) > 0; {
		n := nextUTF8Chunk(rest, 4096, "\n>")
		st, err = farisite.TryHtmlScanChunk(st, rest[:n])
		if err == nil && st.Overflow {
			return st, errors.New("HTML page exceeds scanner bounds")
		}
		rest = rest[n:]
	}
	return st, err
}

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
	out, err := farisite.TryValidateSiteUrl(raw)
	if err != nil || !out.Ok {
		return "", fmt.Errorf("-url needs a plain https address, got %q", raw)
	}
	if out.Normalized == "" {
		return "", nil
	}
	if u, perr := url.Parse(raw); perr != nil || u.Scheme != "https" || u.Host == "" || u.RawQuery != "" || u.Fragment != "" {
		return "", fmt.Errorf("-url needs a plain https address, got %q", raw)
	}
	return out.Normalized, nil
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
		ext := filepath.Ext(name)
		if isText, err := farisite.TryIsCheckedTextExt(ext); err != nil {
			return nil, err
		} else if isText {
			if !utf8.Valid(raw) {
				return nil, fmt.Errorf("%s is not valid UTF-8", name)
			}
			if found, perr := findPrivateMatch(string(raw)); perr != nil {
				return nil, perr
			} else if found != "" {
				return nil, fmt.Errorf("%s contains a private path or address: %q", name, found)
			}
		}
		if ext == ".css" {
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
		links, err := farisite.TryRenderSiteLinks(base, name)
		if err != nil {
			return nil, err
		}
		files[name] = []byte(strings.Replace(string(files[name]), linksPlaceholder+"\n", links, 1))
	}
	robots, err := farisite.TryRenderRobotsTxt(base)
	if err != nil {
		return nil, err
	}
	files["robots.txt"] = []byte(robots)
	if base != "" {
		sm, err := farisite.TryRenderSitemapXml(base)
		if err != nil {
			return nil, err
		}
		files["sitemap.xml"] = []byte(sm)
	}
	return files, nil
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
		v, verr := farisite.TryCheckListingEntry(name, filepath.Base(name), entry.IsDir(), known)
		if verr != nil {
			return verr
		}
		if v.Code == "skip_dir" {
			return filepath.SkipDir
		}
		if !v.Ok {
			return fmt.Errorf("%s is not listed in main.go", v.Message)
		}
		return nil
	})
}

func sheetHeader(name string) (string, error) {
	return farisite.TryRenderSheetHeader(name)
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
		hdr, err := sheetHeader(name)
		if err != nil {
			return err
		}
		made[name] = append([]byte(hdr), css...)
	}
	for name, css := range made {
		if err := os.WriteFile(filepath.Join(dir, name+".css"), css, 0o644); err != nil {
			return err
		}
	}
	return nil
}

func checkCSS(name, css string) error {
	hdr, err := sheetHeader(strings.TrimSuffix(name, ".css"))
	if err != nil {
		return err
	}
	hasHeader := strings.HasPrefix(css, hdr)
	var hasBad bool
	var urls []string
	for rest := css; len(rest) > 0; {
		n := nextUTF8Chunk(rest, 8192, "\n};")
		sc, serr := farisite.TryScanCssChunk(rest[:n])
		if serr != nil {
			return serr
		}
		if sc.Overflow {
			return fmt.Errorf("%s exceeds CSS scanner bounds", name)
		}
		hasBad, urls, rest = hasBad || sc.HasImportOrEscape, append(urls, sc.Urls...), rest[n:]
	}
	v, err := farisite.TryCheckCssPolicy(name, hasHeader, hasBad, urls, assets)
	if err != nil {
		return err
	}
	if !v.Ok && v.Code == "invalid_url" {
		return fmt.Errorf("%s loads %q, which is not one of the site's fonts", name, v.Message)
	}
	if !v.Ok {
		return fmt.Errorf("%s: %s", name, v.Message)
	}
	return nil
}

func checkPage(name, page string) (map[string]bool, error) {
	sc, err := scanHTML(page)
	if err != nil {
		return nil, err
	}
	v, err := farisite.TryCheckPagePolicy(sc.LinksPlaceholderCount, sc.BraceCount, sc.InlineHit, sc.ExternalHit, sc.Ids)
	if err != nil {
		return nil, err
	}
	if !v.Ok && v.Code == "dup_id" {
		return nil, fmt.Errorf("%s uses id %q twice", name, v.Message)
	}
	if !v.Ok {
		return nil, fmt.Errorf("%s %s", name, v.Message)
	}
	ids := make(map[string]bool, len(sc.Ids))
	for _, id := range sc.Ids {
		ids[id] = true
	}
	return ids, nil
}

// checkLinks makes sure every link inside the site leads somewhere.
func checkLinks(name, page string, files map[string][]byte, ids map[string]map[string]bool) error {
	sc, err := scanHTML(page)
	if err != nil {
		return err
	}
	served := mapKeys(files)
	var pageIDs []farisite.PageIDEntry
	for pg, idMap := range ids {
		for id := range idMap {
			pageIDs = append(pageIDs, farisite.PageIDEntry{Page: pg, Id: id})
		}
	}
	if v, err := farisite.TryCheckPageLinks(name, sc.Refs, served, pageIDs); err != nil {
		return err
	} else if !v.Ok {
		return fmt.Errorf("%s links to %q (%s)", name, v.Message, v.Code)
	}
	return nil
}

func mapKeys(m map[string][]byte) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	return keys
}

// write replaces the contents of a build directory. It refuses a directory
// that holds anything it would not have put there itself.
func write(out string, files map[string][]byte) error {
	generated := mapKeys(files)
	if err := filepath.WalkDir(out, func(path string, entry os.DirEntry, err error) error {
		if errors.Is(err, os.ErrNotExist) && path == out {
			return filepath.SkipAll
		}
		if err != nil || entry.IsDir() {
			return err
		}
		name, relErr := filepath.Rel(out, path)
		if relErr != nil {
			return relErr
		}
		if v, verr := farisite.TryCheckWriteEntry(filepath.ToSlash(name), generated); verr != nil {
			return verr
		} else if !v.Ok {
			return fmt.Errorf("%s holds %s, which this build did not make; use an empty directory", out, v.Message)
		}
		return nil
	}); err != nil {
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
