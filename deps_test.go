package mater_test

import (
	"bytes"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

const (
	materModulePath  = "github.com/WillBeebe/mater"
	pgwireModulePath = "github.com/WillBeebe/pgwire"
)

var pureCorePackages = []string{
	".",
	"./activity",
	"./budget",
	"./decision",
	"./durable",
	"./effect",
	"./graph",
	"./kernel",
	"./memory",
	"./obligation",
	"./projection",
	"./taskpoll",
}

func runMaterGoCmd(t *testing.T, args ...string) string {
	t.Helper()
	var stdout, stderr bytes.Buffer
	cmd := exec.Command("go", args...)
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		msg := strings.TrimSpace(stderr.String())
		if msg == "" {
			msg = strings.TrimSpace(stdout.String())
		}
		t.Fatalf("go %s failed (%v): %s", strings.Join(args, " "), err, msg)
	}
	return stdout.String()
}

func parseGoMajorMinor(ver string) (int, int, error) {
	parts := strings.Split(strings.TrimSpace(ver), ".")
	if len(parts) < 2 || len(parts) > 3 {
		return 0, 0, fmt.Errorf("invalid go version %q", ver)
	}
	maj, err := strconv.Atoi(parts[0])
	if err != nil {
		return 0, 0, fmt.Errorf("invalid go major %q: %w", ver, err)
	}
	minV, err := strconv.Atoi(parts[1])
	if err != nil {
		return 0, 0, fmt.Errorf("invalid go minor %q: %w", ver, err)
	}
	if len(parts) == 3 {
		if _, err := strconv.Atoi(parts[2]); err != nil {
			return 0, 0, fmt.Errorf("invalid go patch %q: %w", ver, err)
		}
	}
	return maj, minV, nil
}

func validateMaterGoMod(content string) error {
	normalized := strings.ReplaceAll(content, "\r\n", "\n")
	var (
		foundModule string
		foundGo     string
		foundPGWire bool
		inRequire   bool
	)
	for i, raw := range strings.Split(normalized, "\n") {
		line := raw
		if idx := strings.Index(line, "//"); idx >= 0 {
			line = line[:idx]
		}
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		if strings.HasPrefix(line, "replace ") || line == "replace(" || strings.HasPrefix(line, "replace (") {
			return fmt.Errorf("go.mod line %d contains disallowed replace directive: %q", i+1, raw)
		}
		if line == "require (" || line == "require(" {
			inRequire = true
			continue
		}
		if inRequire {
			if line == ")" {
				inRequire = false
				continue
			}
			fields := strings.Fields(line)
			if len(fields) < 2 {
				return fmt.Errorf("go.mod line %d has malformed require entry: %q", i+1, raw)
			}
			if fields[0] != pgwireModulePath {
				return fmt.Errorf("go.mod line %d requires disallowed module %q (only %s allowed)", i+1, fields[0], pgwireModulePath)
			}
			if !strings.HasPrefix(fields[1], "v") {
				return fmt.Errorf("go.mod line %d has unpinned version %q for %s", i+1, fields[1], fields[0])
			}
			foundPGWire = true
			continue
		}
		fields := strings.Fields(line)
		switch fields[0] {
		case "module":
			if len(fields) != 2 {
				return fmt.Errorf("go.mod line %d has malformed module directive: %q", i+1, raw)
			}
			foundModule = fields[1]
		case "go":
			if len(fields) != 2 {
				return fmt.Errorf("go.mod line %d has malformed go directive: %q", i+1, raw)
			}
			foundGo = fields[1]
		case "require":
			if len(fields) < 3 {
				return fmt.Errorf("go.mod line %d has malformed require directive: %q", i+1, raw)
			}
			if fields[1] != pgwireModulePath {
				return fmt.Errorf("go.mod line %d requires disallowed module %q (only %s allowed)", i+1, fields[1], pgwireModulePath)
			}
			if !strings.HasPrefix(fields[2], "v") {
				return fmt.Errorf("go.mod line %d has unpinned version %q for %s", i+1, fields[2], fields[1])
			}
			foundPGWire = true
		}
	}
	if foundModule != materModulePath {
		return fmt.Errorf("go.mod module = %q, want %q", foundModule, materModulePath)
	}
	if foundGo == "" {
		return fmt.Errorf("go.mod missing go version directive")
	}
	maj, minV, err := parseGoMajorMinor(foundGo)
	if err != nil {
		return err
	}
	if maj < 1 || (maj == 1 && minV < 26) {
		return fmt.Errorf("go.mod declares go %s, minimum floor is 1.26.0", foundGo)
	}
	if !foundPGWire {
		return fmt.Errorf("go.mod missing required pinned dependency %s", pgwireModulePath)
	}
	return nil
}

func validateMaterModuleList(output string, allowWorkspace bool) error {
	normalized := strings.ReplaceAll(output, "\r\n", "\n")
	var hasRoot, hasPGWire bool
	for _, raw := range strings.Split(normalized, "\n") {
		line := strings.TrimSpace(raw)
		if line == "" {
			continue
		}
		fields := strings.Fields(line)
		modPath := fields[0]
		hasReplace := len(fields) >= 2 && fields[len(fields)-1] == "REPLACE"
		if hasReplace && !allowWorkspace {
			return fmt.Errorf("replace directive disallowed in mater module list: %q", line)
		}
		switch modPath {
		case materModulePath:
			hasRoot = true
		case pgwireModulePath:
			hasPGWire = true
			if !allowWorkspace {
				if len(fields) < 2 || !strings.HasPrefix(fields[1], "v") {
					return fmt.Errorf("expected pinned version for %s, got %q", pgwireModulePath, line)
				}
			}
		default:
			return fmt.Errorf("disallowed module in mater: %q (only %s and %s allowed)", modPath, materModulePath, pgwireModulePath)
		}
	}
	if !hasRoot {
		return fmt.Errorf("missing root module %s in go list -m output", materModulePath)
	}
	if !hasPGWire {
		return fmt.Errorf("missing required module %s in go list -m output", pgwireModulePath)
	}
	return nil
}

func isMaterPkg(pkg string) bool {
	return pkg == materModulePath || strings.HasPrefix(pkg, materModulePath+"/")
}

func isForbiddenNetworkOrSQLPkg(pkg string) bool {
	return pkg == "net" || strings.HasPrefix(pkg, "net/") ||
		pkg == "database/sql" || strings.HasPrefix(pkg, "database/sql/")
}

func validatePureCoreDeps(allDepsOutput, nonStdDepsOutput string) error {
	for _, raw := range strings.Split(strings.ReplaceAll(nonStdDepsOutput, "\r\n", "\n"), "\n") {
		pkg := strings.TrimSpace(raw)
		if pkg == "" {
			continue
		}
		if !isMaterPkg(pkg) {
			return fmt.Errorf("pure core mater package transitively imports non-mater package %q", pkg)
		}
		if pkg == materModulePath+"/checkpoint" || strings.HasPrefix(pkg, materModulePath+"/checkpoint/") {
			return fmt.Errorf("pure core mater package must not import %q", pkg)
		}
	}
	for _, raw := range strings.Split(strings.ReplaceAll(allDepsOutput, "\r\n", "\n"), "\n") {
		pkg := strings.TrimSpace(raw)
		if pkg == "" {
			continue
		}
		if isForbiddenNetworkOrSQLPkg(pkg) {
			return fmt.Errorf("pure core mater package must not import %q", pkg)
		}
	}
	return nil
}

func validateBudgetLeafDeps(allDepsOutput, nonStdDepsOutput string) error {
	budgetPkg := materModulePath + "/budget"
	fariPolicyPkg := materModulePath + "/effect/faripolicy"
	for _, raw := range strings.Split(strings.ReplaceAll(nonStdDepsOutput, "\r\n", "\n"), "\n") {
		pkg := strings.TrimSpace(raw)
		if pkg == "" {
			continue
		}
		if pkg != budgetPkg && pkg != fariPolicyPkg {
			return fmt.Errorf("mater/budget must remain a pure leaf (only %s allowed), found %q", fariPolicyPkg, pkg)
		}
	}
	for _, raw := range strings.Split(strings.ReplaceAll(allDepsOutput, "\r\n", "\n"), "\n") {
		pkg := strings.TrimSpace(raw)
		if pkg == "" {
			continue
		}
		if isForbiddenNetworkOrSQLPkg(pkg) {
			return fmt.Errorf("mater/budget must not import %q", pkg)
		}
	}
	return nil
}

func validateObligationDeps(directImportsOutput, allDepsOutput, nonStdDepsOutput string) error {
	obligationPkg := materModulePath + "/obligation"
	obligationInternalPrefix := obligationPkg + "/internal/"
	effectPkg := materModulePath + "/effect"
	fariEffectPkg := effectPkg + "/internal/farieffect"
	for _, raw := range strings.Split(strings.ReplaceAll(directImportsOutput, "\r\n", "\n"), "\n") {
		pkg := strings.TrimSpace(raw)
		if pkg == "" {
			continue
		}
		if pkg == "time" || strings.HasPrefix(pkg, "time/") {
			return fmt.Errorf("mater/obligation must not directly import %q (no clock reads)", pkg)
		}
	}
	for _, raw := range strings.Split(strings.ReplaceAll(nonStdDepsOutput, "\r\n", "\n"), "\n") {
		pkg := strings.TrimSpace(raw)
		if pkg == "" {
			continue
		}
		if pkg != obligationPkg && !strings.HasPrefix(pkg, obligationInternalPrefix) && pkg != effectPkg && pkg != fariEffectPkg {
			return fmt.Errorf("mater/obligation may import only stdlib, mater/effect, and obligation/internal/*, found %q", pkg)
		}
	}
	for _, raw := range strings.Split(strings.ReplaceAll(allDepsOutput, "\r\n", "\n"), "\n") {
		pkg := strings.TrimSpace(raw)
		if pkg == "" {
			continue
		}
		if isForbiddenNetworkOrSQLPkg(pkg) {
			return fmt.Errorf("mater/obligation must not import %q", pkg)
		}
	}
	return nil
}

func validateGraphStdlibOnly(allDepsOutput, nonStdDepsOutput string) error {
	graphPkg := materModulePath + "/graph"
	for _, raw := range strings.Split(strings.ReplaceAll(nonStdDepsOutput, "\r\n", "\n"), "\n") {
		pkg := strings.TrimSpace(raw)
		if pkg == "" {
			continue
		}
		if pkg != graphPkg {
			return fmt.Errorf("mater/graph must be 100%% stdlib-only and independent of root mater, found %q", pkg)
		}
	}
	for _, raw := range strings.Split(strings.ReplaceAll(allDepsOutput, "\r\n", "\n"), "\n") {
		pkg := strings.TrimSpace(raw)
		if pkg == "" {
			continue
		}
		if isForbiddenNetworkOrSQLPkg(pkg) {
			return fmt.Errorf("mater/graph must not import %q", pkg)
		}
	}
	return nil
}

func validateKernelDeps(directImportsOutput, allDepsOutput, nonStdDepsOutput string) error {
	graphPkg := materModulePath + "/graph"
	for _, raw := range strings.Split(strings.ReplaceAll(directImportsOutput, "\r\n", "\n"), "\n") {
		pkg := strings.TrimSpace(raw)
		if pkg == "" {
			continue
		}
		if isForbiddenNetworkOrSQLPkg(pkg) {
			return fmt.Errorf("mater/kernel must not import %q", pkg)
		}
		if isMaterPkg(pkg) {
			if pkg != materModulePath && pkg != graphPkg {
				return fmt.Errorf("mater/kernel may import root mater and mater/graph only, found direct import %q", pkg)
			}
			continue
		}
		if strings.Contains(pkg, ".") {
			return fmt.Errorf("mater/kernel must not directly import external package %q", pkg)
		}
	}
	return validatePureCoreDeps(allDepsOutput, nonStdDepsOutput)
}

func validateNoKernelInRootOrGraph(importsOrDepsOutput string) error {
	kernelPkg := materModulePath + "/kernel"
	for _, raw := range strings.Split(strings.ReplaceAll(importsOrDepsOutput, "\r\n", "\n"), "\n") {
		pkg := strings.TrimSpace(raw)
		if pkg == "" {
			continue
		}
		if pkg == kernelPkg || strings.HasPrefix(pkg, kernelPkg+"/") {
			return fmt.Errorf("root mater and mater/graph must never import %q", pkg)
		}
	}
	return nil
}

func validateCheckpointProdDeps(allDepsOutput, nonStdDepsOutput string) error {
	allowedNonStd := map[string]bool{
		pgwireModulePath + "/cas":                  true,
		pgwireModulePath + "/cas/internal/faricas": true,
	}
	var sawPGWireCAS bool
	for _, raw := range strings.Split(strings.ReplaceAll(nonStdDepsOutput, "\r\n", "\n"), "\n") {
		pkg := strings.TrimSpace(raw)
		if pkg == "" {
			continue
		}
		if pkg == pgwireModulePath+"/cas" {
			sawPGWireCAS = true
		}
		if isMaterPkg(pkg) || allowedNonStd[pkg] {
			continue
		}
		return fmt.Errorf("mater/checkpoint production closure imports disallowed package %q", pkg)
	}
	if !sawPGWireCAS {
		return fmt.Errorf("mater/checkpoint production closure must import %s/cas", pgwireModulePath)
	}
	for _, raw := range strings.Split(strings.ReplaceAll(allDepsOutput, "\r\n", "\n"), "\n") {
		pkg := strings.TrimSpace(raw)
		if pkg == "" {
			continue
		}
		if isForbiddenNetworkOrSQLPkg(pkg) {
			return fmt.Errorf("mater/checkpoint production closure must not import %q", pkg)
		}
	}
	return nil
}

func validateNoPGWireDriverImports(importsOutput string) error {
	for _, raw := range strings.Split(strings.ReplaceAll(importsOutput, "\r\n", "\n"), "\n") {
		pkg := strings.TrimSpace(raw)
		if pkg == "" {
			continue
		}
		if pkg == pgwireModulePath+"/driver" || strings.HasPrefix(pkg, pgwireModulePath+"/driver/") {
			return fmt.Errorf("mater must never import %q (registers database/sql driver on init)", pkg)
		}
		if pkg == "database/sql" || strings.HasPrefix(pkg, "database/sql/") {
			return fmt.Errorf("mater must never import %q", pkg)
		}
	}
	return nil
}

func TestGoModPolicy(t *testing.T) {
	goModOut := strings.TrimSpace(runMaterGoCmd(t, "env", "GOMOD"))
	if filepath.Base(goModOut) != "go.mod" {
		t.Fatalf("go env GOMOD = %q, want path ending in go.mod", goModOut)
	}
	data, err := os.ReadFile(goModOut)
	if err != nil {
		t.Fatalf("read %s: %v", goModOut, err)
	}
	if err := validateMaterGoMod(string(data)); err != nil {
		t.Fatal(err)
	}
}

func TestAllowedModuleGraph(t *testing.T) {
	gowork := strings.TrimSpace(runMaterGoCmd(t, "env", "GOWORK"))
	allowWorkspace := gowork != "" && gowork != "off"

	// Under an active scratch GOWORK where pgwire is uncached in GOMODCACHE,
	// `go list -m all` may attempt proxy lookup on the pinned pgwire version;
	// inspect the active main/workspace module list in that case, while strictly
	// running `go list -m all` whenever GOWORK=off.
	args := []string{"list", "-m", "-f", "{{.Path}} {{.Version}}{{if .Replace}} REPLACE{{end}}"}
	if !allowWorkspace {
		args = append(args, "all")
	}
	out := runMaterGoCmd(t, args...)
	if err := validateMaterModuleList(out, allowWorkspace); err != nil {
		t.Fatal(err)
	}
}

func TestPureCorePackagesStdlibOnly(t *testing.T) {
	allArgs := append([]string{"list", "-f", "{{.ImportPath}}", "-deps"}, pureCorePackages...)
	nonStdArgs := append([]string{"list", "-f", "{{if not .Standard}}{{.ImportPath}}{{end}}", "-deps"}, pureCorePackages...)
	allOut := runMaterGoCmd(t, allArgs...)
	nonStdOut := runMaterGoCmd(t, nonStdArgs...)
	if err := validatePureCoreDeps(allOut, nonStdOut); err != nil {
		t.Fatal(err)
	}
}

func TestBudgetLeafDeps(t *testing.T) {
	allOut := runMaterGoCmd(t, "list", "-f", "{{.ImportPath}}", "-deps", "./budget")
	nonStdOut := runMaterGoCmd(t, "list", "-f", "{{if not .Standard}}{{.ImportPath}}{{end}}", "-deps", "./budget")
	if err := validateBudgetLeafDeps(allOut, nonStdOut); err != nil {
		t.Fatal(err)
	}
}

func TestObligationDeps(t *testing.T) {
	directOut := runMaterGoCmd(t, "list", "-f", `{{range .Imports}}{{.}}{{"\n"}}{{end}}`, "./obligation", "./obligation/internal/fariobligation")
	allOut := runMaterGoCmd(t, "list", "-f", "{{.ImportPath}}", "-deps", "./obligation")
	nonStdOut := runMaterGoCmd(t, "list", "-f", "{{if not .Standard}}{{.ImportPath}}{{end}}", "-deps", "./obligation")
	if err := validateObligationDeps(directOut, allOut, nonStdOut); err != nil {
		t.Fatal(err)
	}
}

func TestGraphStdlibOnly(t *testing.T) {
	allOut := runMaterGoCmd(t, "list", "-f", "{{.ImportPath}}", "-deps", "./graph")
	nonStdOut := runMaterGoCmd(t, "list", "-f", "{{if not .Standard}}{{.ImportPath}}{{end}}", "-deps", "./graph")
	if err := validateGraphStdlibOnly(allOut, nonStdOut); err != nil {
		t.Fatal(err)
	}
}

func TestKernelPureDependencies(t *testing.T) {
	directOut := runMaterGoCmd(t, "list", "-f", `{{range .Imports}}{{.}}{{"\n"}}{{end}}`, "./kernel")
	allOut := runMaterGoCmd(t, "list", "-f", "{{.ImportPath}}", "-deps", "./kernel")
	nonStdOut := runMaterGoCmd(t, "list", "-f", "{{if not .Standard}}{{.ImportPath}}{{end}}", "-deps", "./kernel")
	if err := validateKernelDeps(directOut, allOut, nonStdOut); err != nil {
		t.Fatal(err)
	}
}

func TestRootAndGraphNeverImportKernel(t *testing.T) {
	depsOut := runMaterGoCmd(t, "list", "-f", "{{.ImportPath}}", "-deps", ".", "./graph")
	if err := validateNoKernelInRootOrGraph(depsOut); err != nil {
		t.Fatal(err)
	}
	testImportsOut := runMaterGoCmd(t, "list", "-f", `{{range .Imports}}{{.}}{{"\n"}}{{end}}{{range .TestImports}}{{.}}{{"\n"}}{{end}}{{range .XTestImports}}{{.}}{{"\n"}}{{end}}`, ".", "./graph")
	if err := validateNoKernelInRootOrGraph(testImportsOut); err != nil {
		t.Fatal(err)
	}
}

func TestCheckpointProductionClosure(t *testing.T) {
	allOut := runMaterGoCmd(t, "list", "-f", "{{.ImportPath}}", "-deps", "./checkpoint")
	nonStdOut := runMaterGoCmd(t, "list", "-f", "{{if not .Standard}}{{.ImportPath}}{{end}}", "-deps", "./checkpoint")
	if err := validateCheckpointProdDeps(allOut, nonStdOut); err != nil {
		t.Fatal(err)
	}
}

func TestNoPGWireDriverImport(t *testing.T) {
	out := runMaterGoCmd(t, "list", "-f", `{{range .Imports}}{{.}}{{"\n"}}{{end}}{{range .TestImports}}{{.}}{{"\n"}}{{end}}{{range .XTestImports}}{{.}}{{"\n"}}{{end}}`, "./...")
	if err := validateNoPGWireDriverImports(out); err != nil {
		t.Fatal(err)
	}
}

func TestDependencyPolicyValidators(t *testing.T) {
	t.Run("go_mod", func(t *testing.T) {
		cases := []struct {
			name    string
			content string
			wantErr bool
		}{
			{
				name:    "valid_single_require",
				content: "module github.com/WillBeebe/mater\n\ngo 1.26.0\n\nrequire github.com/WillBeebe/pgwire v0.1.1\n",
				wantErr: false,
			},
			{
				name:    "valid_block_require",
				content: "module github.com/WillBeebe/mater\n\ngo 1.26.0\n\nrequire (\n\tgithub.com/WillBeebe/pgwire v0.2.0\n)\n",
				wantErr: false,
			},
			{
				name:    "negative_forbidden_extra_module",
				content: "module github.com/WillBeebe/mater\n\ngo 1.26.0\n\nrequire (\n\tgithub.com/WillBeebe/pgwire v0.2.0\n\tgithub.com/jackc/pgx/v5 v5.0.0\n)\n",
				wantErr: true,
			},
			{
				name:    "negative_replace_directive",
				content: "module github.com/WillBeebe/mater\n\ngo 1.26.0\n\nrequire github.com/WillBeebe/pgwire v0.2.0\n\nreplace github.com/WillBeebe/pgwire => ../pgwire\n",
				wantErr: true,
			},
			{
				name:    "negative_go_1_25_regression",
				content: "module github.com/WillBeebe/mater\n\ngo 1.25.0\n\nrequire github.com/WillBeebe/pgwire v0.2.0\n",
				wantErr: true,
			},
			{
				name:    "negative_pgwirex_spoof",
				content: "module github.com/WillBeebe/mater\n\ngo 1.26.0\n\nrequire github.com/WillBeebe/pgwirex v0.2.0\n",
				wantErr: true,
			},
			{
				name:    "negative_missing_pgwire",
				content: "module github.com/WillBeebe/mater\n\ngo 1.26.0\n",
				wantErr: true,
			},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				err := validateMaterGoMod(tc.content)
				if (err != nil) != tc.wantErr {
					t.Fatalf("validateMaterGoMod(%s) err=%v, wantErr=%v", tc.name, err, tc.wantErr)
				}
			})
		}
	})

	t.Run("module_list", func(t *testing.T) {
		cases := []struct {
			name           string
			out            string
			allowWorkspace bool
			wantErr        bool
		}{
			{
				name:    "valid_strict",
				out:     "github.com/WillBeebe/mater \ngithub.com/WillBeebe/pgwire v0.1.1\n",
				wantErr: false,
			},
			{
				name:    "negative_forbidden_extra_module",
				out:     "github.com/WillBeebe/mater \ngithub.com/WillBeebe/pgwire v0.2.0\ngolang.org/x/sys v0.49.0\n",
				wantErr: true,
			},
			{
				name:    "negative_replace_marker",
				out:     "github.com/WillBeebe/mater \ngithub.com/WillBeebe/pgwire v0.2.0 REPLACE\n",
				wantErr: true,
			},
			{
				name:    "negative_pgwirex_spoof",
				out:     "github.com/WillBeebe/mater \ngithub.com/WillBeebe/pgwirex v0.2.0\n",
				wantErr: true,
			},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				err := validateMaterModuleList(tc.out, tc.allowWorkspace)
				if (err != nil) != tc.wantErr {
					t.Fatalf("validateMaterModuleList(%s) err=%v, wantErr=%v", tc.name, err, tc.wantErr)
				}
			})
		}
	})

	t.Run("pure_core_leak", func(t *testing.T) {
		if err := validatePureCoreDeps("context\nfmt\ngithub.com/WillBeebe/mater/effect\n", "github.com/WillBeebe/mater/effect\n"); err != nil {
			t.Fatalf("expected valid pure core deps, got %v", err)
		}
		if err := validatePureCoreDeps("context\ngithub.com/WillBeebe/pgwire/cas\n", "github.com/WillBeebe/pgwire/cas\n"); err == nil {
			t.Fatal("expected pure core pgwire/cas leak to fail")
		}
		if err := validatePureCoreDeps("context\ngithub.com/WillBeebe/mater/checkpoint\n", "github.com/WillBeebe/mater/checkpoint\n"); err == nil {
			t.Fatal("expected pure core mater/checkpoint leak to fail")
		}
		if err := validatePureCoreDeps("context\nnet\n", ""); err == nil {
			t.Fatal("expected pure core net import leak to fail")
		}
	})

	t.Run("budget_leaf_deps", func(t *testing.T) {
		budgetPkg := materModulePath + "/budget"
		fariPolicyPkg := materModulePath + "/effect/faripolicy"
		validNonStd := budgetPkg + "\n" + fariPolicyPkg + "\n"
		if err := validateBudgetLeafDeps("errors\nfmt\nsync\n"+validNonStd, validNonStd); err != nil {
			t.Fatalf("expected valid budget leaf deps, got %v", err)
		}
		for _, bad := range []string{
			materModulePath,
			materModulePath + "/effect",
			materModulePath + "/graph",
			materModulePath + "/kernel",
			materModulePath + "/checkpoint",
			pgwireModulePath + "/cas",
		} {
			if err := validateBudgetLeafDeps(validNonStd+bad+"\n", validNonStd+bad+"\n"); err == nil {
				t.Fatalf("expected budget importing %s to fail", bad)
			}
		}
		for _, badStd := range []string{"net", "database/sql"} {
			if err := validateBudgetLeafDeps(badStd+"\n"+validNonStd, validNonStd); err == nil {
				t.Fatalf("expected budget importing %s to fail", badStd)
			}
		}
	})

	t.Run("obligation_deps", func(t *testing.T) {
		obPkg := materModulePath + "/obligation"
		fariObPkg := obPkg + "/internal/fariobligation"
		effPkg := materModulePath + "/effect"
		fariEffPkg := effPkg + "/internal/farieffect"
		validDirect := "errors\nfmt\n" + effPkg + "\n" + fariObPkg + "\n"
		validNonStd := obPkg + "\n" + fariObPkg + "\n" + effPkg + "\n" + fariEffPkg + "\n"
		if err := validateObligationDeps(validDirect, "errors\nfmt\n"+validNonStd, validNonStd); err != nil {
			t.Fatalf("expected valid obligation deps, got %v", err)
		}
		for _, bad := range []string{
			materModulePath,
			materModulePath + "/graph",
			materModulePath + "/kernel",
			materModulePath + "/budget",
			materModulePath + "/checkpoint",
			materModulePath + "/effect/faripolicy",
			pgwireModulePath + "/cas",
		} {
			if err := validateObligationDeps(validDirect, validNonStd+bad+"\n", validNonStd+bad+"\n"); err == nil {
				t.Fatalf("expected obligation importing %s to fail", bad)
			}
		}
		for _, badStd := range []string{"net", "database/sql"} {
			if err := validateObligationDeps(validDirect, badStd+"\n"+validNonStd, validNonStd); err == nil {
				t.Fatalf("expected obligation importing %s to fail", badStd)
			}
		}
		if err := validateObligationDeps(validDirect+"time\n", "time\n"+validNonStd, validNonStd); err == nil {
			t.Fatal("expected obligation directly importing time to fail")
		}
	})

	t.Run("graph_stdlib_only", func(t *testing.T) {
		graphPkg := materModulePath + "/graph"
		if err := validateGraphStdlibOnly("crypto/sha256\nencoding/hex\n"+graphPkg+"\n", graphPkg+"\n"); err != nil {
			t.Fatalf("expected valid graph stdlib deps, got %v", err)
		}
		for _, bad := range []string{
			materModulePath,
			materModulePath + "/effect",
			materModulePath + "/checkpoint",
			pgwireModulePath + "/cas",
		} {
			if err := validateGraphStdlibOnly(graphPkg+"\n"+bad+"\n", graphPkg+"\n"+bad+"\n"); err == nil {
				t.Fatalf("expected graph importing %s to fail", bad)
			}
		}
		if err := validateGraphStdlibOnly("net\n"+graphPkg+"\n", graphPkg+"\n"); err == nil {
			t.Fatal("expected graph importing net to fail")
		}
	})

	t.Run("kernel_pure_deps", func(t *testing.T) {
		graphPkg := materModulePath + "/graph"
		validDirect := "crypto/sha256\nencoding/hex\n" + materModulePath + "\n" + graphPkg + "\n"
		validNonStd := materModulePath + "\n" + graphPkg + "\n" + materModulePath + "/kernel\n"
		if err := validateKernelDeps(validDirect, "crypto/sha256\n"+validNonStd, validNonStd); err != nil {
			t.Fatalf("expected valid kernel deps, got %v", err)
		}
		for _, badDirect := range []string{
			materModulePath + "/checkpoint",
			materModulePath + "/effect",
			materModulePath + "/memory",
			pgwireModulePath + "/cas",
			"net",
			"database/sql",
		} {
			if err := validateKernelDeps(validDirect+badDirect+"\n", validNonStd, validNonStd); err == nil {
				t.Fatalf("expected kernel direct import %s to fail", badDirect)
			}
		}
		if err := validateNoKernelInRootOrGraph(materModulePath + "\n" + materModulePath + "/activity\n"); err != nil {
			t.Fatalf("expected valid root imports without kernel, got %v", err)
		}
		if err := validateNoKernelInRootOrGraph(materModulePath + "/kernel\n"); err == nil {
			t.Fatal("expected root/graph importing kernel to fail")
		}
	})

	t.Run("checkpoint_prod_closure", func(t *testing.T) {
		goodNonStd := "github.com/WillBeebe/mater\ngithub.com/WillBeebe/mater/checkpoint\ngithub.com/WillBeebe/pgwire/cas\ngithub.com/WillBeebe/pgwire/cas/internal/faricas\n"
		if err := validateCheckpointProdDeps("context\nencoding/json\n"+goodNonStd, goodNonStd); err != nil {
			t.Fatalf("expected valid checkpoint closure, got %v", err)
		}
		for _, bad := range []string{
			"github.com/WillBeebe/pgwire/cas/pg",
			"github.com/WillBeebe/pgwire/cas/wal",
			"github.com/WillBeebe/pgwire/cas/rpc",
			"github.com/WillBeebe/pgwire/driver",
			"github.com/WillBeebe/pgwirex/cas",
		} {
			if err := validateCheckpointProdDeps(goodNonStd+bad+"\n", goodNonStd+bad+"\n"); err == nil {
				t.Fatalf("expected checkpoint prod closure importing %s to fail", bad)
			}
		}
		if err := validateCheckpointProdDeps("net\n"+goodNonStd, goodNonStd); err == nil {
			t.Fatal("expected checkpoint prod closure importing net to fail")
		}
		if err := validateCheckpointProdDeps("database/sql\n"+goodNonStd, goodNonStd); err == nil {
			t.Fatal("expected checkpoint prod closure importing database/sql to fail")
		}
	})

	t.Run("pgwire_driver_forbidden", func(t *testing.T) {
		if err := validateNoPGWireDriverImports("context\ngithub.com/WillBeebe/pgwire/cas\ngithub.com/WillBeebe/pgwire/cas/wal\n"); err != nil {
			t.Fatalf("expected valid imports without driver, got %v", err)
		}
		if err := validateNoPGWireDriverImports("github.com/WillBeebe/pgwire/driver\n"); err == nil {
			t.Fatal("expected pgwire/driver import to fail")
		}
		if err := validateNoPGWireDriverImports("database/sql\n"); err == nil {
			t.Fatal("expected database/sql import to fail")
		}
	})
}
