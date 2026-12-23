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
	@mods="$$($(GOENV) $(GO) list -m all)"; \
	if [ "$$mods" != "github.com/WillBeebe/mater" ]; then \
		echo "error: mater must remain stdlib-only, found: $$mods" >&2; \
		exit 1; \
	fi

verify: check-deps vet test-race

site:
	cd site && $(GOENV) $(GO) vet ./... && $(GOENV) $(GO) test -count=1 ./... && $(GOENV) $(GO) run . -check

# Write the site's stylesheets from their .fari sources, using a Fari checkout.
site-css:
	$(GO) -C "$(FARI_WIRE)" build -mod=readonly -o "$(CURDIR)/build/faric" ./cmd/faric
	cd site && $(GOENV) $(GO) run . -css -faric "$(CURDIR)/build/faric"
