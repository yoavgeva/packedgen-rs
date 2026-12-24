#!/usr/bin/env bash
# The strict checks of the crates that ship: ferricstore2's lints, the panic
# ratchet, the architecture tests, the docs, and the dependency rules. CI
# runs the same script. The test suites run in their own CI jobs.
set -euo pipefail

root="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
cd -- "$root"

readonly rust_version='1.99.0'
readonly deny_version='0.20.2'
packages=(-p packedgen -p packedgen-bytes -p packedgen-architecture-tests)

deny="$root/.tools/bin/cargo-deny"
[[ -x "$deny" ]] || deny="$(command -v cargo-deny || true)"
if [[ -z "$deny" || "$("$deny" --version)" != "cargo-deny $deny_version" ]]; then
    printf 'Missing cargo-deny %s. Install it with:\n' "$deny_version" >&2
    printf 'cargo +%s install cargo-deny --version %s --locked --root .tools\n' \
        "$rust_version" "$deny_version" >&2
    exit 1
fi

export RUSTUP_TOOLCHAIN="$rust_version"
export CLIPPY_CONF_DIR="$root"
export RUSTDOCFLAGS="${RUSTDOCFLAGS:-} -D warnings"

cargo fmt "${packages[@]}" -- --check
python3 -B -m unittest discover -s scripts/lint -p 'test_*.py'
cargo lint
python3 -B scripts/lint/panic-ratchet.py
cargo doc "${packages[@]}" --no-deps --locked
cargo arch
"$deny" --locked --workspace check --deny unmatched-skip advisories bans licenses sources
