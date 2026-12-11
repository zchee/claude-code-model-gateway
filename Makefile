GOFUMPT_VERSION := v0.12.0
MODERNIZE_VERSION := v0.53.0
GOIMPORTS_REREVISER_VERSION := v4.2.0
GOLANGCI_LINT_VERSION := v2.14.0

# Space-separated, repository-relative package directories, including descendants.
FMT_PATHS ?= .
override shell_quote = '$(subst ','"'"',$(1))'
override fmt_dirs = $(or $(strip $(FMT_PATHS)),.)
override fmt_paths = $(foreach dir,$(fmt_dirs),$(call shell_quote,$(dir)))
override fmt_packages = $(foreach dir,$(fmt_dirs),$(call shell_quote,$(if $(filter . ./,$(dir)),./...,./$(patsubst ./%,%,$(patsubst %/,%,$(dir)))/...)))
override imports_flags := -project-name=github.com/zchee/claude-model-gateway -use-cache -cache-fast-skip -rm-unused -set-alias -recursive

# Preserve trailing newlines in directory names when capturing pwd output.
override validate_fmt_paths = root=$$(pwd -P && printf .) || exit 1; root=$${root%??}; \
	for dir in $(fmt_paths); do \
		case "/$$dir/" in \
			/-*|//*|*/../*|*...*) \
				printf 'invalid FMT_PATHS entry: %s (must not start with - or / or contain a .. component or ...)\n' "$$dir" >&2; exit 1 ;; \
		esac; \
		if ! resolved=$$(cd -P "./$$dir" 2>/dev/null && pwd -P && printf .); then \
			printf 'invalid FMT_PATHS entry: %s (not an accessible directory)\n' "$$dir" >&2; exit 1; \
		fi; \
		case "$${resolved%??}" in \
			"$$root"|"$${root%/}"/*) ;; \
			*) printf 'invalid FMT_PATHS entry: %s (resolves outside the checkout)\n' "$$dir" >&2; exit 1 ;; \
		esac; \
	done

# Keep the guard and the protected command in one shell, even with make -i or -k.
override require_test_venue = if [ -L hack ] || [ -L hack/venue-check ]; then \
		printf '%s\n' 'not a test venue: hack and hack/venue-check must not be symbolic links' >&2; exit 1; \
	elif [ ! -f hack/venue-check ] || [ ! -x hack/venue-check ]; then \
		printf '%s\n' 'not a test venue: hack/venue-check is missing or not executable' >&2; exit 1; \
	elif ! ./hack/venue-check; then \
		printf '%s\n' 'not a test venue: hack/venue-check failed' >&2; exit 1; \
	fi

# Build the native test fixture once per process tier, after the venue guard, and link its identity.
override run_native_process_tests = $(require_test_venue) && (set -eu; \
	d=$$(mktemp -d "$${RUNNER_TEMP:-$${TMPDIR:-/tmp}}/mgwf.XXXXXXXX"); \
	trap 'rm -rf -- "$$d"' EXIT; trap 'exit 1' HUP INT TERM; \
	start=$$(date +%s); \
	raw=$$(od -An -N16 -tx1 /dev/urandom) || { printf '%s\n' 'native fixture tag: od failed' >&2; exit 1; }; \
	tag=$$(printf '%s' "$$raw" | tr -d '[:space:]'); \
	case "$$tag" in *[!0123456789abcdef]*) printf '%s\n' 'native fixture tag: not lowercase hexadecimal' >&2; exit 1;; esac; \
	case "$$tag" in ????????????????????????????????) ;; *) printf '%s\n' 'native fixture tag: not 32 digits' >&2; exit 1;; esac; \
	cc -std=c11 -O2 -Wall -Wextra -Werror -DFIXTURE_JOB=\"$$tag\" \
		internal/gatewaytest/testdata/native-fixture.c -o "$$d/observer" >&2; \
	chmod 0500 "$$d/observer"; \
	case "$$(uname -s)" in Linux) sum=$$(sha256sum < "$$d/observer"); id=$$(stat -c '%d:%i' "$$d/observer");; \
	Darwin) sum=$$(shasum -a 256 < "$$d/observer"); id=$$(stat -f '%d:%i' "$$d/observer");; \
	*) printf '%s\n' 'unsupported native fixture venue' >&2; exit 1;; esac; \
	inst_imgs=""; inst_ids=""; \
	for v in 1 2 3 4; do \
		cc -std=c11 -O2 -Wall -Wextra -Werror -DFIXTURE_JOB=\"$$tag\" -DFIXTURE_VARIANT=$$v \
			internal/gatewaytest/testdata/native-fixture.c -o "$$d/observer-$$v" >&2; \
		chmod 0500 "$$d/observer-$$v"; \
		case "$$(uname -s)" in Linux) vsum=$$(sha256sum < "$$d/observer-$$v"); vid=$$(stat -c '%d:%i' "$$d/observer-$$v");; \
		Darwin) vsum=$$(shasum -a 256 < "$$d/observer-$$v"); vid=$$(stat -f '%d:%i' "$$d/observer-$$v");; \
		esac; \
		inst_imgs="$${inst_imgs:+$${inst_imgs}:}$$d/observer-$$v"; \
		inst_ids="$${inst_ids:+$${inst_ids},}$$v:$$tag:$${vsum%% *}:$$vid"; \
	done; \
	printf 'native fixture build: %ss\n' "$$(($$(date +%s)-start))" >&2; \
	MODEL_GATEWAY_TEST_NATIVE_IMAGE="$$d/observer" \
	MODEL_GATEWAY_TEST_NATIVE_INSTALLER_IMAGES="$$inst_imgs" \
	go test $(1) -count=1 -tags process \
		-ldflags="-X github.com/zchee/claude-model-gateway/internal/gatewaytest.nativeFixtureIdentity=$$tag:$${sum%% *}:$$id -X github.com/zchee/claude-model-gateway/internal/gatewaytest.nativeInstallerIdentities=$$inst_ids" ./...)

override run_script = if [ -f "hack/$@" ] && [ -x "hack/$@" ]; then \
		"./hack/$@"; \
	else \
		printf 'hack/%s is missing or not executable\n' "$@" >&2; exit 1; \
	fi

TRIPWIRE_NAME ?= phase-0-baseline
unexport TRIPWIRE_NAME

.PHONY: build vet build-windows fmt fmt-check env-doc lint check-test-venue test test-process test-json test-process-json conformance baseline-node assertion-sites bench bench-ac9 tripwire tools

build:
	go build ./...

vet:
	go vet ./...

build-windows:
	GOOS=windows GOARCH=amd64 go build ./...

# A nonempty GOFLAGS overrides Go's saved defaults. Keep module metadata unchanged.
override fmt_environment := GOFLAGS=-mod=readonly GOWORK=off
# modernize's -tags flag is a no-op; GOFLAGS passes tags to go list.
override fmt_process_flags := GOFLAGS='-mod=readonly -tags=process'
override fmt_rehearsal_flags := GOFLAGS='-mod=readonly -tags=process,rehearsal'
# modernize fails when its patterns match no package, which is what a directory whose
# files all carry the process tag gives without the tag. A go list failure is not a skip.
override no_untagged_packages = { untagged=$$(go list -- $(fmt_packages) 2>/dev/null) && [ -z "$$untagged" ]; }

fmt:
	@$(validate_fmt_paths); \
	export $(fmt_environment); \
	gofmt -s -w -- $(fmt_paths) && \
	gofumpt -w -extra -- $(fmt_paths) && \
	{ $(no_untagged_packages) || modernize -fix -test -- $(fmt_packages); } && \
	$(fmt_process_flags) modernize -fix -test -- $(fmt_packages) && \
	$(fmt_rehearsal_flags) modernize -fix -test -- $(fmt_packages) && \
	goimports-rereviser $(imports_flags) -- $(fmt_paths)

# Analyze the requested target, but build the pure-Go envdoc tool for the host.
fmt-check:
	@$(validate_fmt_paths); \
	export $(fmt_environment); \
	status=0; \
	check() { \
		output=$$("$$@") || status=1; \
		if [ -n "$$output" ]; then printf '%s\n' "$$output"; status=1; fi; \
	}; \
	check gofmt -s -l -- $(fmt_paths); \
	check gofumpt -l -extra -- $(fmt_paths); \
	$(no_untagged_packages) || check modernize -fix -diff -test -- $(fmt_packages); \
	check env $(fmt_process_flags) modernize -fix -diff -test -- $(fmt_packages); \
	check env $(fmt_rehearsal_flags) modernize -fix -diff -test -- $(fmt_packages); \
	check goimports-rereviser $(imports_flags) -list-diff -- $(fmt_paths); \
	host_os=$$(go env GOHOSTOS) && host_arch=$$(go env GOHOSTARCH) || exit 1; \
	check env GOOS="$$host_os" GOARCH="$$host_arch" GOAMD64=v1 GOARM64=v8.0 CGO_ENABLED=0 \
		go run ./internal/tools/envdoc -check docs/env.md; \
	exit "$$status"

env-doc:
	$(fmt_environment) go run ./internal/tools/envdoc docs/env.md

lint:
	./hack/lint-venue
	./hack/parity-check structure
	golangci-lint run
	golangci-lint run --build-tags process
	golangci-lint run --build-tags process,rehearsal

check-test-venue:
	@$(require_test_venue)

test:
	@$(require_test_venue) && go test -count=1 ./...

test-process:
	@$(call run_native_process_tests,-timeout=18m)

test-json:
	@$(require_test_venue) && go test -json -count=1 ./...

test-process-json:
	@$(call run_native_process_tests,-json -timeout=18m)

.PHONY: test-race test-process-race test-race-json test-process-race-json

test-race:
	@$(require_test_venue) && go test -race -count=1 ./...

test-process-race:
	@$(call run_native_process_tests,-race -timeout=18m)

test-race-json:
	@$(require_test_venue) && go test -race -json -count=1 ./...

test-process-race-json:
	@$(call run_native_process_tests,-race -json -timeout=18m)

.PHONY: json-goldens toolschema-goldens toolschema-supplement fuzz-settings

json-goldens:
	@$(require_test_venue) && node hack/json-goldens.mjs

toolschema-goldens toolschema-supplement:
	@$(require_test_venue) && source_root=$$(./hack/pinned-source) && \
		plugin="$$source_root/plugins/model-gateway" && \
		deps=$$(mktemp -d) && trap 'rm -rf -- "$$deps"' EXIT && \
		cp "$$plugin/package.json" "$$plugin/package-lock.json" "$$deps/" && \
		npm --prefix "$$deps" ci --include=dev --ignore-scripts --no-audit --no-fund >&2 && \
		node hack/toolschema-goldens.mjs "$$plugin" "$$deps" "$@"

.PHONY: mod-tools mod-check

# npm ci rejects a lockfile missing an optional dependency named by the CLI.
# Claude Code 2.1.345 names an unpublished Windows arm64 package at that version,
# so mods/package.json overrides that child to the newest published version.
# Remove the override when the CLI pin changes or that package is published.
mod-tools:
	npm --prefix mods ci --include=dev --include=optional --no-audit --no-fund

# Run outside the checkout so Claude Code does not require workspace trust.
mod-check:
	@npm --prefix mods run typecheck && ( \
		root=$$(pwd -P) && \
		base=$$(CDPATH= cd -- "$${RUNNER_TEMP:-$${TMPDIR:-/tmp}}" && pwd -P) || exit 1; \
		case "$$base/" in "$$root/"*) \
			printf '%s\n' 'mod-check: temporary directory must be outside the checkout' >&2; exit 1 ;; \
		esac; \
		d=$$(mktemp -d "$${base%/}/gateway-switch.XXXXXXXX") || exit 1; \
		trap 'rm -rf -- "$$d"' EXIT; trap 'exit 1' HUP INT TERM; \
		mkdir "$$d/home" && cd "$$d" && \
		env -i HOME="$$d/home" PATH="$$PATH" "$$root/mods/node_modules/.bin/claude" plugin validate --strict "$$root/mods/gateway-switch" && \
		env -i HOME="$$d/home" PATH="$$PATH" "$$root/mods/node_modules/.bin/claude" plugin test "$$root/mods/gateway-switch" \
	)

fuzz-settings:
	@$(require_test_venue) && go test -run='^$$' -fuzz='^FuzzSettingsNoEdit$$' -parallel=4 -fuzztime=60s -fuzzminimizetime=1s ./internal/jsonx

.PHONY: conformance-static check-scope-leftover build-conformance-binary conformance-export conformance-export-verify
build-conformance-binary:
	@$(require_test_venue) && go build -o "$${GOBIN:?missing venue binary directory}/conformance-model-gateway" .

conformance-export:
	@$(require_test_venue) && ./hack/conformance-export run

conformance-export-verify:
	@./hack/conformance-export verify "$${EXPORT_DIR:?set EXPORT_DIR to the export directory}"
check-scope-leftover:
	@$(require_test_venue) && test "$$CONFORMANCE_VENUE_SCOPED" = 1 || exit 97; \
		sleep 60 </dev/null >/dev/null 2>&1 &

conformance-static:
	@bash hack/conformance-static

conformance baseline-node assertion-sites bench:
	@$(require_test_venue) && $(run_script)

bench-ac9:
	@$(require_test_venue) && BENCH_PAIR=1 ./hack/bench

tripwire:
	@./hack/tripwire compare $(call shell_quote,$(value TRIPWIRE_NAME))

tools:
	go install mvdan.cc/gofumpt@$(GOFUMPT_VERSION)
	go install golang.org/x/tools/go/analysis/passes/modernize/cmd/modernize@$(MODERNIZE_VERSION)
	go install github.com/zchee/goimports-rereviser/v4@$(GOIMPORTS_REREVISER_VERSION)
	go install github.com/golangci/golangci-lint/v2/cmd/golangci-lint@$(GOLANGCI_LINT_VERSION)
