GO ?= go
GOENV := GOWORK=off GOPROXY=off
FARI_WIRE ?= ../fari/wire

.PHONY: test test-race vet conformance check-deps verify site site-css

test:
	$(GOENV) $(GO) test -count=1 ./...

test-race:
	$(GOENV) $(GO) test -race -shuffle=on -count=1 ./...

vet:
	$(GOENV) $(GO) vet ./...

conformance:
	$(GOENV) $(GO) test -race -shuffle=on -v -count=1 ./contracttest

check-deps:
	@set -eu; \
	mods="$$($(GOENV) $(GO) list -m -f '{{.Path}} {{.Version}}{{if .Replace}} REPLACE{{end}}' all)"; \
	printf '%s\n' "$$mods" | while IFS= read -r line; do \
		[ -n "$$line" ] || continue; \
		case "$$line" in \
			*" REPLACE") echo "error: replace directive disallowed in mater: $$line" >&2; exit 1 ;; \
			"github.com/WillBeebe/mater "*) ;; \
			"github.com/WillBeebe/pgwire v"*) ;; \
			*) echo "error: disallowed module in mater (only pinned github.com/WillBeebe/pgwire allowed): $$line" >&2; exit 1 ;; \
		esac; \
	done; \
	printf '%s\n' "$$mods" | grep -q '^github\.com/WillBeebe/pgwire v' || { \
		echo "error: expected pinned github.com/WillBeebe/pgwire in go list -m all" >&2; exit 1; \
	}; \
	bad_pure="$$($(GOENV) $(GO) list -f '{{if not .Standard}}{{.ImportPath}}{{end}}' -deps . ./activity ./budget ./decision ./durable ./effect ./graph ./kernel ./memory ./obligation ./projection ./taskpoll | grep -v '^github\.com/WillBeebe/mater' || true)"; \
	if [ -n "$$bad_pure" ]; then \
		echo "error: pure mater packages must remain stdlib-only, found: $$bad_pure" >&2; \
		exit 1; \
	fi; \
	bad_obligation="$$($(GOENV) $(GO) list -f '{{if not .Standard}}{{.ImportPath}}{{end}}' -deps ./obligation | grep -Ev '^github\.com/WillBeebe/mater/(obligation(/internal/.*)?|effect(/internal/farieffect)?)$$' || true)"; \
	if [ -n "$$bad_obligation" ]; then \
		echo "error: mater/obligation may import only stdlib, mater/effect, and obligation/internal/*, found: $$bad_obligation" >&2; \
		exit 1; \
	fi; \
	bad_obligation_std="$$($(GOENV) $(GO) list -f '{{.ImportPath}}' -deps ./obligation | grep -E '^(net(/|$$)|database/sql(/|$$))' || true)"; \
	if [ -n "$$bad_obligation_std" ]; then \
		echo "error: mater/obligation must not import net or database/sql, found: $$bad_obligation_std" >&2; \
		exit 1; \
	fi; \
	bad_obligation_time="$$($(GOENV) $(GO) list -f '{{range .Imports}}{{.}}{{"\n"}}{{end}}' ./obligation ./obligation/internal/fariobligation | grep -E '^time(/|$$)' || true)"; \
	if [ -n "$$bad_obligation_time" ]; then \
		echo "error: mater/obligation must not directly import time (no clock reads), found: $$bad_obligation_time" >&2; \
		exit 1; \
	fi; \
	bad_budget="$$($(GOENV) $(GO) list -f '{{if not .Standard}}{{.ImportPath}}{{end}}' -deps ./budget | grep -Ev '^github\.com/WillBeebe/mater/(budget|effect/faripolicy)$$' || true)"; \
	if [ -n "$$bad_budget" ]; then \
		echo "error: mater/budget must remain a pure leaf (cannot import root mater, graph, kernel, checkpoint, or external packages), found: $$bad_budget" >&2; \
		exit 1; \
	fi; \
	bad_budget_std="$$($(GOENV) $(GO) list -f '{{.ImportPath}}' -deps ./budget | grep -E '^(net(/|$$)|database/sql(/|$$))' || true)"; \
	if [ -n "$$bad_budget_std" ]; then \
		echo "error: mater/budget must not import net or database/sql, found: $$bad_budget_std" >&2; \
		exit 1; \
	fi; \
	bad_graph="$$($(GOENV) $(GO) list -f '{{if not .Standard}}{{.ImportPath}}{{end}}' -deps ./graph | grep -v '^github\.com/WillBeebe/mater/graph$$' || true)"; \
	if [ -n "$$bad_graph" ]; then \
		echo "error: mater/graph must remain 100% stdlib-only (cannot import root mater or external packages), found: $$bad_graph" >&2; \
		exit 1; \
	fi; \
	bad_kernel_direct="$$($(GOENV) $(GO) list -f '{{range .Imports}}{{.}}{{"\n"}}{{end}}' ./kernel | grep '^github\.com/WillBeebe/mater/' | grep -v '^github\.com/WillBeebe/mater/graph$$' || true)"; \
	if [ -n "$$bad_kernel_direct" ]; then \
		echo "error: mater/kernel may import root mater and mater/graph only, found: $$bad_kernel_direct" >&2; \
		exit 1; \
	fi; \
	bad_kernel_deps="$$($(GOENV) $(GO) list -f '{{.ImportPath}}' -deps ./kernel | grep -E '^(net(/|$$)|database/sql(/|$$)|github\.com/WillBeebe/mater/checkpoint(/|$$)|github\.com/WillBeebe/pgwire(/|$$))' || true)"; \
	if [ -n "$$bad_kernel_deps" ]; then \
		echo "error: mater/kernel must remain 100% pure (zero net/sql/pgwire/checkpoint), found: $$bad_kernel_deps" >&2; \
		exit 1; \
	fi; \
	bad_root_kernel="$$($(GOENV) $(GO) list -f '{{.ImportPath}}' -deps . ./graph | grep -E '^github\.com/WillBeebe/mater/kernel(/|$$)' || true)"; \
	if [ -n "$$bad_root_kernel" ]; then \
		echo "error: root mater and mater/graph must never import mater/kernel, found: $$bad_root_kernel" >&2; \
		exit 1; \
	fi; \
	bad_driver="$$($(GOENV) $(GO) list -f '{{range .Imports}}{{.}}{{"\n"}}{{end}}{{range .TestImports}}{{.}}{{"\n"}}{{end}}{{range .XTestImports}}{{.}}{{"\n"}}{{end}}' ./... | grep '^github\.com/WillBeebe/pgwire/driver' || true)"; \
	if [ -n "$$bad_driver" ]; then \
		echo "error: mater must never import pgwire/driver (init SQL registration), found: $$bad_driver" >&2; \
		exit 1; \
	fi

verify: check-deps vet test-race

site:
	cd site && $(GOENV) $(GO) vet ./... && $(GOENV) $(GO) test -count=1 ./... && $(GOENV) $(GO) run . -check

# Write the site's stylesheets from their .fari sources, using a Fari checkout.
site-css:
	$(GO) -C "$(FARI_WIRE)" build -mod=readonly -o "$(CURDIR)/build/faric" ./cmd/faric
	cd site && $(GOENV) $(GO) run . -css -faric "$(CURDIR)/build/faric"
