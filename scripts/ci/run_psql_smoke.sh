#!/usr/bin/env bash
# Real psql smoke test against a freshly started nodedb server.
#
# Environment overrides:
#   NODEDB_BIN                Path to the nodedb binary (defaults to ci/debug/release under CARGO_TARGET_DIR or target/)
#   NODEDB_PORT_PGWIRE        pgwire port (default: 16432)
#   NODEDB_PORT_HTTP          HTTP healthz port (default: 18080)
#   NODEDB_PORT_NATIVE        Native protocol port (default: 17432)
#   NODEDB_PORT_SYNC          Sync port (default: 19090)
#   NODEDB_PORT_RESP          RESP port (default: 16379)
#   NODEDB_SUPERUSER_PASSWORD Superuser password for user `nodedb` (default: nodedb)
#   NODEDB_DATA_PLANE_CORES   Data-plane core count (default: 1)
#   HEALTHZ_TIMEOUT_SECS      Seconds to wait for /healthz 200 (default: 45)

set -euo pipefail

ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
SQL_FILE="${ROOT}/scripts/ci/psql_smoke.sql"

if ! command -v psql >/dev/null 2>&1; then
    echo "FAIL: psql not found in PATH." >&2
    exit 1
fi
if ! command -v curl >/dev/null 2>&1; then
    echo "FAIL: curl not found in PATH." >&2
    exit 1
fi
if [ ! -f "${SQL_FILE}" ]; then
    echo "FAIL: smoke SQL file not found at ${SQL_FILE}." >&2
    exit 1
fi

TARGET_DIR="${CARGO_TARGET_DIR:-${ROOT}/target}"
if [ -n "${NODEDB_BIN:-}" ]; then
    BIN="${NODEDB_BIN}"
elif [ -x "${TARGET_DIR}/ci/nodedb" ]; then
    BIN="${TARGET_DIR}/ci/nodedb"
elif [ -x "${TARGET_DIR}/debug/nodedb" ]; then
    BIN="${TARGET_DIR}/debug/nodedb"
elif [ -x "${TARGET_DIR}/release/nodedb" ]; then
    BIN="${TARGET_DIR}/release/nodedb"
else
    echo "FAIL: nodedb binary not found. Set NODEDB_BIN or build under ${TARGET_DIR}/{ci,debug,release}/nodedb." >&2
    exit 1
fi

if [ ! -x "${BIN}" ]; then
    echo "FAIL: NODEDB_BIN is not executable: ${BIN}" >&2
    exit 1
fi

PG_PORT="${NODEDB_PORT_PGWIRE:-16432}"
HTTP_PORT="${NODEDB_PORT_HTTP:-18080}"
NATIVE_PORT="${NODEDB_PORT_NATIVE:-17432}"
SYNC_PORT="${NODEDB_PORT_SYNC:-19090}"
RESP_PORT="${NODEDB_PORT_RESP:-16379}"
SUPERUSER_PASSWORD="${NODEDB_SUPERUSER_PASSWORD:-nodedb}"
DATA_PLANE_CORES="${NODEDB_DATA_PLANE_CORES:-1}"
HEALTHZ_TIMEOUT_SECS="${HEALTHZ_TIMEOUT_SECS:-45}"

DATA_DIR="$(mktemp -d -t nodedb-psql-smoke.XXXXXX)"
SERVER_LOG="${DATA_DIR}/server.log"
PSQL_OUT="${DATA_DIR}/psql.out"
SERVER_PID=""

cleanup() {
    if [ -n "${SERVER_PID}" ] && kill -0 "${SERVER_PID}" 2>/dev/null; then
        kill -TERM "${SERVER_PID}" 2>/dev/null || true
        for _ in $(seq 1 25); do
            if ! kill -0 "${SERVER_PID}" 2>/dev/null; then
                break
            fi
            sleep 0.2
        done
        if kill -0 "${SERVER_PID}" 2>/dev/null; then
            kill -KILL "${SERVER_PID}" 2>/dev/null || true
        fi
        wait "${SERVER_PID}" 2>/dev/null || true
    fi
    rm -rf "${DATA_DIR}"
}
trap cleanup EXIT

NODEDB_HOST="127.0.0.1" \
NODEDB_DATA_DIR="${DATA_DIR}" \
NODEDB_DATA_PLANE_CORES="${DATA_PLANE_CORES}" \
NODEDB_PORT_HTTP="${HTTP_PORT}" \
NODEDB_PORT_PGWIRE="${PG_PORT}" \
NODEDB_PORT_NATIVE="${NATIVE_PORT}" \
NODEDB_PORT_SYNC="${SYNC_PORT}" \
NODEDB_PORT_RESP="${RESP_PORT}" \
NODEDB_SUPERUSER_PASSWORD="${SUPERUSER_PASSWORD}" \
RUST_LOG="${RUST_LOG:-error}" \
    "${BIN}" >"${SERVER_LOG}" 2>&1 &
SERVER_PID=$!

# Poll /healthz until HTTP 200 or timeout.
max_attempts=$((HEALTHZ_TIMEOUT_SECS * 5))
ready=0
for _ in $(seq 1 "${max_attempts}"); do
    if ! kill -0 "${SERVER_PID}" 2>/dev/null; then
        echo "FAIL: nodedb exited before becoming ready. Server log:" >&2
        cat "${SERVER_LOG}" >&2 || true
        exit 1
    fi
    if curl -fsS "http://127.0.0.1:${HTTP_PORT}/healthz" >/dev/null 2>&1; then
        ready=1
        break
    fi
    sleep 0.2
done

if [ "${ready}" -ne 1 ]; then
    echo "FAIL: nodedb did not pass /healthz within ${HEALTHZ_TIMEOUT_SECS}s. Server log:" >&2
    cat "${SERVER_LOG}" >&2 || true
    exit 1
fi

if ! PGPASSWORD="${SUPERUSER_PASSWORD}" \
    psql \
    -v ON_ERROR_STOP=1 \
    -h 127.0.0.1 \
    -p "${PG_PORT}" \
    -U nodedb \
    -d default \
    -f "${SQL_FILE}" >"${PSQL_OUT}"; then
    echo "FAIL: psql smoke test failed." >&2
    echo "--- psql output ---" >&2
    cat "${PSQL_OUT}" >&2 || true
    echo "--- server log ---" >&2
    cat "${SERVER_LOG}" >&2 || true
    exit 1
fi

cat "${PSQL_OUT}"

# Check transactional semantics in the captured psql output.
if ! grep -q "tx_commit" "${PSQL_OUT}"; then
    echo "FAIL: committed row 'tx_commit' missing from psql output." >&2
    exit 1
fi
if grep -q "tx_rollback" "${PSQL_OUT}"; then
    echo "FAIL: rolled-back row 'tx_rollback' appeared in psql output." >&2
    exit 1
fi

echo "OK: psql smoke test passed."
