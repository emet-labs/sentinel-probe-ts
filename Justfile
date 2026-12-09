# Tasks for this published mirror of the Sentinel TypeScript Probe SDK (#160, ADR-0032).
#
# Run inside the Devbox shell: `devbox install` once, then `devbox shell`. These
# recipes reuse the canonical gate names of Sentinel's source repository, scoped to
# this one language. The generated proto types under generated/ are committed here
# (a published mirror is consumable from a bare clone), so no recipe generates
# anything; regenerating is described in CONTRIBUTING.md.

build: _deps
    bun run build

test: _deps
    bun run test

lint: _deps
    bun run lint

fmt-check: _deps
    bun run format:check

# Build the public package, inspect its contents and install it in a clean
# Node/TypeScript consumer. No Cloudsmith identity or registry is used.
# Verify the npm tarball before release.
package-check: build
    node scripts/check-package.mjs

# bun install --frozen-lockfile, not bun install: the committed bun.lock is the
# sole dependency graph accepted, matching the source repository's gates.
[private]
_deps:
    bun install --frozen-lockfile
