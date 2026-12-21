#!/usr/bin/env bash
set -euo pipefail

BENCH_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=common/lib.sh
source "${BENCH_DIR}/common/lib.sh"

ALL_SUITES="pjdfstest fio mdtest juicefs-bench lifecycle storage"
SUITES="${SUITES:-${ALL_SUITES}}"

record_suite_run() {
  local suite="$1" rc="$2" dur="$3"
  local tsv="${BENCH_RESULTS_DIR}/suite_runs.tsv"
  local tmp="${tsv}.tmp"
  touch "${tsv}"
  awk -F'\t' -v s="${suite}" 'NF > 0 && $1 != s' "${tsv}" > "${tmp}"
  printf '%s\t%d\t%d\n' "${suite}" "${rc}" "${dur}" >> "${tmp}"
  mv "${tmp}" "${tsv}"
}

run_suite() {
  local suite="$1"
  local start_ts end_ts rc=0
  local metrics_before="${BENCH_RESULTS_DIR}/${suite}_metrics_before.prom"
  local metrics_after="${BENCH_RESULTS_DIR}/${suite}_metrics_after.prom"
  local metrics_json="${BENCH_RESULTS_DIR}/${suite}_metrics.json"
  local metrics_md="${BENCH_RESULTS_DIR}/${suite}_metrics.md"
  rm -f "${metrics_before}" "${metrics_after}" "${metrics_json}" "${metrics_md}"

  if [[ -n "${BOWL_ADMIN_ADDR:-}" ]]; then
    fetch_bowld_metrics "${metrics_before}" || true
  fi

  start_ts="$(date +%s)"
  log_info "=== starting suite: ${suite} ==="

  case "${suite}" in
    pjdfstest|fio|mdtest|juicefs-bench)
      "${BENCH_DIR}/${suite}/run.sh" || rc=$?
      ;;
    lifecycle|storage)
      ensure_bowld_running
      python3 "${BENCH_DIR}/${suite}/run.py" || rc=$?
      ;;
    *)
      log_err "unknown benchmark suite: ${suite}"
      rc=2
      ;;
  esac

  end_ts="$(date +%s)"
  if [[ -n "${BOWL_ADMIN_ADDR:-}" ]]; then
    fetch_bowld_metrics "${metrics_after}" || true
    if [[ -s "${metrics_before}" && -s "${metrics_after}" ]]; then
      if ! python3 "${BENCH_DIR}/common/metrics_diff.py" \
        "${metrics_before}" "${metrics_after}" "${metrics_json}" "${metrics_md}" \
        --suite "${suite}"; then
        log_info "metrics diff failed for suite ${suite} (non-fatal)"
        rm -f "${metrics_json}" "${metrics_md}"
      fi
    fi
    rm -f "${metrics_before}" "${metrics_after}"
  fi

  local dur=$((end_ts - start_ts))
  if [[ "${rc}" -eq 0 ]]; then
    log_info "=== completed suite: ${suite} (${dur}s) ==="
  else
    log_err "=== FAILED suite: ${suite} (exit=${rc}, ${dur}s) ==="
  fi
  record_suite_run "${suite}" "${rc}" "${dur}"
  return "${rc}"
}

build_summary() {
  local summary_md="${BENCH_RESULTS_DIR}/SUMMARY.md"
  local status_json="${BENCH_RESULTS_DIR}/summary_status.json"

  {
    printf '# Bowl Filesystem Benchmark Summary\n\n'
    printf 'Generated at (UTC): `%s`\n\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)"
    if [[ -f "${BENCH_RESULTS_DIR}/machine_spec.md" ]]; then
      cat "${BENCH_RESULTS_DIR}/machine_spec.md"
      printf '\n'
    fi

    printf '## Suite Execution Overview\n\n'
    printf '| Suite | Status | Duration (s) |\n'
    printf '| --- | --- | ---: |\n'
    while IFS=$'\t' read -r s rc dur; do
      [[ -z "${s}" ]] && continue
      local st="PASS"
      [[ "${rc}" -ne 0 ]] && st="FAIL (exit ${rc})"
      printf '| `%s` | %s | %s |\n' "${s}" "${st}" "${dur}"
    done < "${BENCH_RESULTS_DIR}/suite_runs.tsv"
    printf '\n'

    local suite summary_suites=""
    for suite in ${ALL_SUITES} ${SUITES}; do
      case " ${summary_suites} " in
        *" ${suite} "*) ;;
        *) summary_suites="${summary_suites:+${summary_suites} }${suite}" ;;
      esac
    done
    for suite in ${summary_suites}; do
      if [[ -f "${BENCH_RESULTS_DIR}/${suite}.md" ]]; then
        cat "${BENCH_RESULTS_DIR}/${suite}.md"
        printf '\n'
      fi
      if [[ -f "${BENCH_RESULTS_DIR}/${suite}_metrics.md" ]]; then
        cat "${BENCH_RESULTS_DIR}/${suite}_metrics.md"
        printf '\n'
      fi
    done
  } > "${summary_md}"

  python3 - "${BENCH_RESULTS_DIR}/suite_runs.tsv" "${status_json}" <<'PY'
import json
import sys

tsv_path, out_path = sys.argv[1], sys.argv[2]
rows = []
with open(tsv_path, encoding="utf-8") as f:
    for line in f:
        line = line.strip()
        if not line:
            continue
        suite, rc, dur = line.split("\t")
        rows.append({"suite": suite, "exit_code": int(rc), "duration_s": int(dur)})
with open(out_path, "w", encoding="utf-8") as f:
    json.dump({"suites": rows, "all_passed": all(r["exit_code"] == 0 for r in rows)}, f, indent=2)
    f.write("\n")
PY

  log_info "combined benchmark summary written to ${summary_md}"
}

main() {
  mkdir -p "${BENCH_RESULTS_DIR}"
  touch "${BENCH_RESULTS_DIR}/suite_runs.tsv"

  load_volumes_env
  ensure_bowld_running
  collect_machine_spec "${BENCH_RESULTS_DIR}"

  local overall_rc=0 suite
  for suite in ${SUITES}; do
    if ! run_suite "${suite}"; then
      overall_rc=1
    fi
  done

  build_summary
  exit "${overall_rc}"
}

main "$@"
