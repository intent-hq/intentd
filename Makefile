# Pure forwarder for the Rust gates. The recipes live in the intent monorepo
# root Makefile (https://github.com/intent-hq/intent), where this repo is the
# packages/intentd submodule; nothing is duplicated here and cargo is never
# invoked directly. Requested gate targets run together in one root make when
# this checkout is that submodule, so their shared prerequisite ordering and
# command-line variables (RESUME=1,
# GATE_FORCE=1, BASE=<ref>, DRY_RUN=1, ARGS=..., E='<filterset>', COUNT=N, LOAD=1) reach the root make through
# MAKEFLAGS. In a standalone clone the same targets exit 2 and name the
# monorepo command. Unknown targets keep make's ordinary "No rule" failure.
#
# The local targets need neither cargo nor the monorepo: test-release-scripts
# runs the scripts/test-* commands of ci.yml's release-scripts job, skipping
# suites that need CI-only tooling (scripts/release-scripts-local.py), and
# lint-workflows runs the pinned actionlint like ci.yml's release-scripts job;
# new-harness-version makes the routine edits of a harness version bump, and
# method-registries lists every table a daemon method must be registered in.

MONOREPO_ROOT := ../..
FORWARDED_TARGETS := check check-changed test test-changed test-select test-stress gate list-tests update-method-goldens update-surface-goldens coverage-changed coverage-e2e coverage-all fmt shear clippy clippy-postgres check-windows check-macos lint-sources

# Forward only to the intent monorepo: an unrelated Makefile two levels up
# must not be mistaken for it, so ../../.gitmodules has to name this path.
MONOREPO_PRESENT := $(and $(wildcard $(MONOREPO_ROOT)/Makefile),$(shell grep -Eqs '^[[:space:]]*path[[:space:]]*=[[:space:]]*packages/intentd[[:space:]]*$$' $(MONOREPO_ROOT)/.gitmodules && echo yes))

.DEFAULT_GOAL := help
.PHONY: help test-release-scripts lint-workflows new-harness-version method-registries $(FORWARDED_TARGETS)

help:
	@echo "intentd Makefile: forwards the Rust gate targets to the intent monorepo root Makefile."
	@echo ""
	@echo "Targets: $(FORWARDED_TARGETS)"
	@echo ""
	@echo "Requested targets run together in 'make -C $(MONOREPO_ROOT) <targets>' in the monorepo's"
	@echo "packages/intentd submodule ($(MONOREPO_ROOT)/Makefile exists and $(MONOREPO_ROOT)/.gitmodules"
	@echo "names packages/intentd); RESUME=1, GATE_FORCE=1, BASE=<ref>, DRY_RUN=1, ARGS=... and"
	@echo "E='<nextest filterset>' (test-select, test-stress) and COUNT=N LOAD=1 (test-stress) pass through."
	@echo "In a standalone clone the targets exit 2 and name the monorepo command."
	@echo ""
	@echo "Local targets:"
	@echo "  test-release-scripts — run ci.yml's release-scripts job tests, skipping suites"
	@echo "    that need CI-only tooling (exit 1 only on a real failure)."
	@echo "  lint-workflows — run the pinned actionlint with shellcheck over .github/workflows,"
	@echo "    as ci.yml's release-scripts job does (needs actionlint + shellcheck)."
	@echo "  new-harness-version FROM=3.15 TO=3.16 [DRY_RUN=1] — register harness TO as a copy of"
	@echo "    the current FROM (every routine bump edit)."
	@echo "  method-registries [METHOD=terminal.targets] — every registry a daemon method must be in;"
	@echo "    without METHOD, every gap of every method in one report (no build)."

test-release-scripts:
	python3 scripts/release-scripts-local.py

lint-workflows:
	@bash scripts/lint-workflows.sh

new-harness-version:
	@if [ -z "$(FROM)" ] || [ -z "$(TO)" ]; then echo "usage: make new-harness-version FROM=3.15 TO=3.16 [DRY_RUN=1]" >&2; exit 2; fi
	@python3 -I -B scripts/new-harness-version.py --from "$(FROM)" --to "$(TO)" $(if $(DRY_RUN),--dry-run)

method-registries:
	@python3 -I -B scripts/method-registries.py $(if $(METHOD),--method "$(METHOD)")

ifneq ($(MONOREPO_PRESENT),)
# One shared prerequisite preserves MAKECMDGOALS and deduplicates root work,
# including for `make -j gate check` and `make -j check gate`.
.PHONY: forward-gates
$(FORWARDED_TARGETS): forward-gates
forward-gates:
	$(MAKE) -C $(MONOREPO_ROOT) $(filter $(FORWARDED_TARGETS),$(MAKECMDGOALS))
else
$(FORWARDED_TARGETS):
	@echo "make $@: the Rust gates live in the intent monorepo root Makefile — run 'make -C <monorepo-root> $@' from a monorepo checkout (https://github.com/intent-hq/intent)" >&2
	@exit 2
endif
