#!/usr/bin/env bash
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$root"

mode="${1:---quick}"
result_root="${PACKEDGEN_PROOF_RESULTS:-target/cache-proof}"
run_id="${PACKEDGEN_PROOF_RUN_ID:-$(date -u +%Y%m%dT%H%M%SZ)}"
result_dir="$result_root/$run_id"

quick() {
  cargo fmt --all -- --check
  cargo test --locked -p packedgen-research --test direct_cache_differential
  cargo test --locked -p packedgen-research --test direct_packed_cache
  cargo test --locked -p packedgen-research --test direct_cache_allocations
  cargo test --locked -p packedgen --test cache_concurrency_model
  cargo clippy --locked -p packedgen -p packedgen-research --all-targets --all-features -- -D warnings
}

msrv() {
  cargo +1.88.0 check -p packedgen -p packedgen-research --all-targets --all-features
  cargo +1.88.0 check -p packedgen-opthash --all-targets
}

append_csv() {
  local destination="$1"
  shift
  local temporary
  temporary="$(mktemp)"
  "$@" >"$temporary"
  if [[ ! -s "$destination" ]]; then
    cp "$temporary" "$destination"
  else
    tail -n +2 "$temporary" >>"$destination"
  fi
  cat "$temporary"
  rm "$temporary"
}

bench() {
  local entries="${PACKEDGEN_PROOF_ENTRIES:-200000}"
  local operations="${PACKEDGEN_PROOF_OPERATIONS:-2000000}"
  local write_operations="${PACKEDGEN_PROOF_WRITE_OPERATIONS:-$((operations / 5))}"
  local samples="${PACKEDGEN_PROOF_SAMPLES:-9}"
  local threads="${PACKEDGEN_PROOF_THREADS:-1 2 4 8 16}"
  local workloads="${PACKEDGEN_PROOF_WORKLOADS:-read_hit read_miss replace_hit insert_miss insert_miss_batch_32 remove_hit remove_miss touch_hit cache_mix_95 cache_mix_95_pressure cache_mix_95_hot_pressure}"
  local memory_entries="${PACKEDGEN_PROOF_MEMORY_ENTRIES:-100000 1000000}"
  local features="${PACKEDGEN_PROOF_FEATURES:-}"

  mkdir -p "$result_dir"
  : >"$result_dir/throughput.csv"
  : >"$result_dir/memory.csv"
  : >"$result_dir/latency.csv"

  for workload in $workloads; do
    for thread_count in $threads; do
      append_csv "$result_dir/throughput.csv" \
        cargo run --locked --quiet --release -p packedgen-research --features "$features" --example cache_probe -- \
        "$entries" "$operations" "$thread_count" "$samples" "$workload"
    done
  done

  for count in $memory_entries; do
    append_csv "$result_dir/memory.csv" \
      cargo run --locked --quiet --release -p packedgen-research --features "$features" --example memory_probe -- \
      direct-packed-cache-mixed-value64 "$count"
    append_csv "$result_dir/memory.csv" \
      cargo run --locked --quiet --release -p packedgen-research --features "$features" --example memory_probe -- \
      direct-packed-cache-batch-admission-mixed-value64 "$count"
    append_csv "$result_dir/memory.csv" \
      cargo run --locked --quiet --release -p packedgen-research --features "$features" --example memory_probe -- \
      papaya-cache-compact-mixed-value64 "$count"
    append_csv "$result_dir/memory.csv" \
      cargo run --locked --quiet --release -p packedgen-research --features "$features" --example memory_probe -- \
      papaya-cache-inline-compact-mixed-value64 "$count"
  done

  append_csv "$result_dir/latency.csv" \
    cargo run --locked --quiet --release -p packedgen-research --features "$features" --example cache_latency_probe -- \
    "$entries" "$operations" "$write_operations" 8 2 "$samples"

  printf 'PackedGen cache proof results: %s\n' "$result_dir"
}

soak() {
  PACKEDGEN_SOAK_OPERATIONS="${PACKEDGEN_SOAK_OPERATIONS:-2000000}" \
    cargo test --release -p packedgen-research --test direct_cache_differential \
    concurrent_reclamation_and_rebuild_soak -- --ignored --nocapture
}

# Runs a command that selects one test by its exact name. A name that matches
# no test, as after a rename, fails rather than passing with no test run.
one_test() {
  local log
  log="$(mktemp)"
  "$@" 2>&1 | tee "$log"
  if ! grep -Eq 'test result: .*[^0-9]1 passed;' "$log"; then
    printf 'not one test ran for: %s\n' "$*" >&2
    rm "$log"
    return 1
  fi
  rm "$log"
}

miri_exact() {
  local flags="$1"
  shift
  one_test env MIRIFLAGS="$flags" cargo +nightly miri test -p packedgen-research "$@" -- --exact
}

miri_focused() {
  local flags="${MIRIFLAGS:--Zmiri-permissive-provenance}"
  cargo +nightly miri setup
  miri_exact "$flags" --lib cache_arena::tests::stale_handle_cannot_read_reused_slot
  miri_exact "$flags" --lib \
    cache_arena::tests::partial_direct_reservation_releases_only_unused_slots
  miri_exact "$flags" --lib \
    cache_arena::tests::retired_value_drop_can_activate_first_mutation_on_the_same_arena
  miri_exact "$flags" --lib \
    generation_map::tests::mutable_only_guarded_insert_automatically_uses_route_hash_and_preserves_length
  miri_exact "$flags" --lib \
    cache::tests::direct_cloned_read_releases_reclamation_without_borrowing_the_cache
  miri_exact "$flags" --lib \
    cache::tests::direct_cloned_guard_keeps_no_arena_epoch_between_reads
  miri_exact "$flags" --lib \
    cache::tests::direct_shareable_guard_automatically_bounds_its_reader_epoch
  # PtrHash's global Rayon pool retains worker threads through process exit and
  # currently trips Stacked Borrows inside Crossbeam. Tree Borrows validates
  # PackedGen's deferred-drop path; leak-ignore applies only to that global pool.
  miri_exact "$flags -Zmiri-tree-borrows -Zmiri-ignore-leaks" --lib \
    generation_map::tests::deferred_generation_drop_waits_for_read_cache_and_explicit_reclaim
  miri_exact "$flags" --test direct_packed_cache protected_value_survives_replacement
  miri_exact "$flags" --test direct_packed_cache \
    miri_conditional_block_and_boxed_reclaimers_coexist
  miri_exact "$flags" --test direct_packed_cache \
    miri_concurrent_replacement_and_reclamation_smoke
  miri_exact "$flags" --test direct_packed_cache \
    guarded_admission_batches_keep_public_accounting_and_rebuild_exact
  miri_exact "$flags" --features prepared-keys --test direct_packed_cache \
    prepared_replacement_pipeline_recycles_and_drops_values_exactly_once
  miri_exact "$flags" --test direct_packed_cache \
    unbounded_admission_batch_publishes_length_immediately
}

# ShardedCache and its arena. With PACKEDGEN_MIRI_PARTITION set to a
# cargo-nextest partition, such as slice:1/2, this runs that share of the
# tests through nextest, an interpreter per test, several at once.
miri_sharded() {
  cargo +nightly miri setup
  if [[ -n "${PACKEDGEN_MIRI_PARTITION:-}" ]]; then
    MIRIFLAGS="${MIRIFLAGS:--Zmiri-permissive-provenance}" \
      cargo +nightly miri nextest run -p packedgen --lib --no-fail-fast \
      --partition "$PACKEDGEN_MIRI_PARTITION" \
      -E 'test(/^sharded_(cache|arena)::tests::/) | test(/^sharded_cache::model_check::/)'
  else
    MIRIFLAGS="${MIRIFLAGS:--Zmiri-permissive-provenance}" \
      cargo +nightly miri test -p packedgen --lib -- sharded_cache::tests sharded_arena::tests \
      sharded_cache::model_check
  fi
}

miri() {
  miri_focused
  miri_sharded
}

sanitizers() {
  local target
  local tsan="-Zsanitizer=thread"
  target="${PACKEDGEN_SANITIZER_TARGET:-$(rustc +nightly -vV | awk '/^host:/ { print $2 }')}"
  RUSTFLAGS="-Zsanitizer=address" RUSTDOCFLAGS="-Zsanitizer=address" \
    cargo +nightly test --target "$target" -p packedgen-research --test direct_packed_cache -- --test-threads=1
  one_test env RUSTFLAGS="$tsan" RUSTDOCFLAGS="$tsan" \
    cargo +nightly test -Zbuild-std --target "$target" -p packedgen-research \
    --test direct_packed_cache concurrent_replacement_and_pinned_reads_stay_valid -- --exact
  one_test env RUSTFLAGS="$tsan" RUSTDOCFLAGS="$tsan" \
    cargo +nightly test -Zbuild-std --target "$target" -p packedgen-research --features prepared-keys \
    --test direct_packed_cache \
    concurrent_prepared_replacement_batches_recycle_without_lost_values -- --exact
  RUSTFLAGS="-Zsanitizer=address" RUSTDOCFLAGS="-Zsanitizer=address" \
    cargo +nightly test --target "$target" -p packedgen --lib -- sharded_cache::tests sharded_arena::tests \
    sharded_cache::model_check
  RUSTFLAGS="-Zsanitizer=address" RUSTDOCFLAGS="-Zsanitizer=address" \
    cargo +nightly test --target "$target" -p packedgen --test sharded_cache_every_operation
  RUSTFLAGS="$tsan" RUSTDOCFLAGS="$tsan" \
    cargo +nightly test -Zbuild-std --target "$target" -p packedgen --test sharded_cache_every_operation
  # The threaded tests. A test that moves away must not leave a filter that
  # matches nothing, which libtest reports as a success.
  local raced=(
    sharded_cache::tests::races::
    sharded_cache::tests::resize::racing
    sharded_cache::tests::loading::
    sharded_cache::tests::async_loading::
    sharded_cache::tests::reclamation::
    sharded_cache::tests::supersede::loads_racing
    sharded_cache::tests::placeholder::callers_wait
    sharded_cache::model_check::owners::
  )
  local tests filter
  tests="$(RUSTFLAGS="$tsan" RUSTDOCFLAGS="$tsan" cargo +nightly test -Zbuild-std --target "$target" \
    -p packedgen --lib -- --list)"
  for filter in "${raced[@]}"; do
    if ! grep -Fq -- "$filter" <<<"$tests"; then
      printf 'no test matches the filter %s\n' "$filter" >&2
      return 1
    fi
  done
  RUSTFLAGS="$tsan" RUSTDOCFLAGS="$tsan" \
    cargo +nightly test -Zbuild-std --target "$target" -p packedgen --lib -- "${raced[@]}"
}

memory_soak() {
  local entries="${PACKEDGEN_SOAK_ENTRIES:-200000}"
  local cycles="${PACKEDGEN_SOAK_CYCLES:-50}"
  local threads="${PACKEDGEN_SOAK_THREADS:-8}"
  local features="${PACKEDGEN_SOAK_FEATURES:-gxhash}"
  mkdir -p "$result_dir"
  : >"$result_dir/memory-soak.csv"
  append_csv "$result_dir/memory-soak.csv" \
    cargo run --quiet --release -p packedgen-research --features "$features" --example cache_memory_soak -- \
    direct "$entries" "$cycles" "$threads"
  append_csv "$result_dir/memory-soak.csv" \
    cargo run --quiet --release -p packedgen-research --features "$features" --example cache_memory_soak -- \
    papaya-inline "$entries" "$cycles" "$threads"
  printf 'PackedGen memory-soak results: %s\n' "$result_dir/memory-soak.csv"
}

endurance() {
  local entries="${PACKEDGEN_ENDURANCE_ENTRIES:-200000}"
  local seconds="${PACKEDGEN_ENDURANCE_SECONDS:-86400}"
  local threads="${PACKEDGEN_ENDURANCE_THREADS:-16}"
  local maximum_growth_bps="${PACKEDGEN_ENDURANCE_MAX_GROWTH_BPS:-2500}"
  local maximum_trend_bps="${PACKEDGEN_ENDURANCE_MAX_TREND_BPS:-500}"
  local report_every="${PACKEDGEN_ENDURANCE_REPORT_EVERY:-1000}"
  local features="${PACKEDGEN_ENDURANCE_FEATURES:-gxhash,jemalloc-probe}"
  local cpuset="${PACKEDGEN_ENDURANCE_CPUSET:-}"
  local -a command=(
    cargo run --quiet --release -p packedgen-research --features "$features" --example cache_memory_soak --
    direct "$entries" 0 "$threads" "$seconds"
  )
  if [[ -n "$cpuset" ]]; then
    if [[ "$(uname -s)" != "Linux" ]] || ! command -v taskset >/dev/null 2>&1; then
      printf 'PACKEDGEN_ENDURANCE_CPUSET requires Linux taskset\n' >&2
      return 2
    fi
    command=(taskset --cpu-list "$cpuset" "${command[@]}")
  fi
  mkdir -p "$result_dir"
  : >"$result_dir/endurance.csv"
  {
    uname -a
    rustc -vV
    printf 'entries=%s\nseconds=%s\nthreads=%s\nmaximum_growth_bps=%s\nmaximum_trend_bps=%s\nreport_every=%s\nfeatures=%s\ncpuset=%s\n' \
      "$entries" "$seconds" "$threads" "$maximum_growth_bps" "$maximum_trend_bps" "$report_every" "$features" "$cpuset"
    if command -v lscpu >/dev/null 2>&1; then
      lscpu
    fi
  } >"$result_dir/endurance-environment.txt"
  PACKEDGEN_SOAK_MAX_GROWTH_BPS="$maximum_growth_bps" \
    PACKEDGEN_SOAK_REPORT_EVERY="$report_every" \
    _RJEM_MALLOC_CONF="${_RJEM_MALLOC_CONF:-narenas:1,dirty_decay_ms:0,muzzy_decay_ms:0,tcache:false}" \
    append_csv "$result_dir/endurance.csv" \
    "${command[@]}"
  awk -F, -v expected_seconds="$seconds" -v maximum_trend_bps="$maximum_trend_bps" '
    NR > 2 {
      live[++samples] = $9
      final_elapsed = $3
    }
    END {
      if (samples < 2) {
        print "endurance analysis needs at least two post-baseline samples" > "/dev/stderr"
        exit 1
      }
      if (final_elapsed + 0.001 < expected_seconds) {
        printf "endurance stopped early: %.3f < %.3f seconds\n", final_elapsed, expected_seconds > "/dev/stderr"
        exit 1
      }
      first = int(samples / 10) + 1
      middle = int((first + samples) / 2)
      for (row = first; row <= middle; row++) {
        early_sum += live[row]
        early_count++
      }
      for (row = middle + 1; row <= samples; row++) {
        late_sum += live[row]
        late_count++
      }
      early = early_sum / early_count
      late = late_sum / late_count
      printf "endurance live-byte trend: early=%.0f late=%.0f limit=+%.2f%%\n", early, late, maximum_trend_bps / 100.0
      if (late * 10000 > early * (10000 + maximum_trend_bps)) {
        print "endurance live-memory trend exceeded the configured bound" > "/dev/stderr"
        exit 1
      }
    }
  ' "$result_dir/endurance.csv"
  printf 'PackedGen endurance results: %s\n' "$result_dir/endurance.csv"
}

case "$mode" in
  --quick)
    quick
    ;;
  --msrv)
    msrv
    ;;
  --bench)
    bench
    ;;
  --soak)
    soak
    ;;
  --miri)
    miri
    ;;
  --miri-focused)
    miri_focused
    ;;
  --miri-sharded)
    miri_sharded
    ;;
  --sanitizers)
    sanitizers
    ;;
  --memory-soak)
    memory_soak
    ;;
  --endurance)
    endurance
    ;;
  --all)
    quick
    msrv
    bench
    soak
    ;;
  *)
    printf 'usage: %s [--quick|--msrv|--bench|--soak|--miri|--miri-focused|--miri-sharded|--sanitizers|--memory-soak|--endurance|--all]\n' "$0" >&2
    exit 2
    ;;
esac
