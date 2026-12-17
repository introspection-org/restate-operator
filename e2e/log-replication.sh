#!/usr/bin/env bash
#
# e2e driver for spec.cluster.logReplication. See restatedev/restate-operator#195.
#
# A three-node RestateCluster is provisioned at log replication 1, then raised
# to 2 while an invocation is in flight. Each change is asserted on Restate's
# own view, as the "Growing clusters" procedure verifies it
# (https://docs.restate.dev/server/clusters#growing-clusters): the cluster
# configuration from `restatectl config get`, and every log in
# `restatectl logs list` at the new replication. Invocations through the
# ingress must keep answering, and the one in flight must complete. The
# operator's status is asserted only where it is the contract under test
# (status.observed and the LogReplicationSynced condition).
#
# Restate version matters. The operator holds a change while a log-server is
# not read-write only where the server reports its storage state through
# GetIdent, which Restate added after v1.8.1 (restatedev/restate#5623). The
# read-only scenario runs on such a server and is skipped, with a warning,
# on an older one.
#
# Prerequisites on PATH: kind, kubectl, helm, docker, jq, just, curl.
#
# Usage:
#   e2e/log-replication.sh                 # full run, tears the cluster down at the end
#   KEEP=1 e2e/log-replication.sh          # keep the cluster for inspection
#   SKIP_BUILD=1 e2e/log-replication.sh    # reuse already-loaded images
#   RESTATE_IMAGE=restatedev/restate:1.8.2 e2e/log-replication.sh
#
set -euo pipefail

CLUSTER_NAME="${CLUSTER_NAME:-restate-log-replication-e2e}"
RESTATE_IMAGE="${RESTATE_IMAGE:-restatedev/restate:1.8.1}"
RD_NAME="${RD_NAME:-greeter}"
# How long the invocation in flight across a change sleeps. Must outlast the
# change and the log reconfiguration, or it stops testing what it says.
INFLIGHT_SECONDS="${INFLIGHT_SECONDS:-90}"
INGRESS_PORT="${INGRESS_PORT:-18082}"
ADMIN_PORT="${ADMIN_PORT:-19072}"
# shellcheck source=e2e/lib.sh
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
trap e2e_trap_cleanup EXIT

# ---- Restate-side queries (the assertions that matter) --------------------
# Each swallows its own failure: they run under `set -euo pipefail`, mostly
# from `wait_until`, where "not yet" and "call failed" must behave alike.
rctl() { kc -n "$RESTATE_NS" exec restate-0 -- restatectl "$@" 2>/dev/null || true; }

# The cluster configuration's log replication, e.g. "{node: 2}".
config_log_replication() {
  rctl config get | sed -n 's/.*Log replication: \({[^}]*}\).*/\1/p' | head -n1
}
config_is() { [[ "$(config_log_replication)" == "{node: $1}" ]]; }

# True when every log's current segment reports {node: N}. A segment's
# replication is fixed when it is created, so this turns true only once
# Restate has reconfigured every log onto a new segment.
all_logs_at() {
  local rows matching
  rows="$(rctl logs list | grep -E '^ *[0-9]+ ' || true)"
  [[ -n "$rows" ]] || return 1
  matching="$(grep -cF "{node: $1}" <<<"$rows" || true)"
  [[ "$matching" == "$(wc -l <<<"$rows")" ]]
}

node_id() { rctl nodes list | awk -v n="$1" '$3 == n { print $1 }' | head -n1; }

greet_answers() {
  curl -sSf --max-time 10 "localhost:${INGRESS_PORT}/Greeter/greet" \
    -H 'content-type: application/json' -d '"probe"' 2>/dev/null | jq -e '.message' >/dev/null
}

# Start a slowGreet that sleeps across a change, synchronously in the
# background; its response body proves it completed.
INFLIGHT_FILE=""; INFLIGHT_PID=""
start_inflight() {
  INFLIGHT_FILE="$(mktemp)"
  curl -sS --max-time $((INFLIGHT_SECONDS + 120)) "localhost:${INGRESS_PORT}/Greeter/slowGreet" \
    -H 'content-type: application/json' \
    -d "{\"name\":\"inflight\",\"delaySeconds\":${INFLIGHT_SECONDS}}" >"$INFLIGHT_FILE" 2>&1 &
  INFLIGHT_PID=$!
  info "invocation in flight for ${INFLIGHT_SECONDS}s"
}
inflight_completed() {
  wait "$INFLIGHT_PID" 2>/dev/null || true
  jq -e '.message' "$INFLIGHT_FILE" >/dev/null 2>&1
}

dump_diagnostics() {
  echo "${YELLOW}--- diagnostics ---${RST}"
  echo "  ### RestateCluster status"
  rc_json | jq '.status' 2>&1 | sed 's/^/  /' || true
  local cmd
  for cmd in "status" "partitions list" "logs list" "nodes list --extra"; do
    echo "  ### restatectl ${cmd}"
    # shellcheck disable=SC2086 # split the subcommand into words
    rctl ${cmd} | sed 's/^/  /'
  done
  # Bifrost's watchdog moves each log to a new replication on the node that
  # prefers writing it, and logs each attempt as "[Auto Improvement]".
  local i
  for i in 0 1 2; do
    echo "  ### restate-${i} log reconfiguration"
    kc -n "$RESTATE_NS" logs "restate-${i}" 2>/dev/null \
      | grep -E 'Auto Improvement|reconfigur|Insufficient' | tail -n 20 | sed 's/^/  /' || true
  done
  echo "  ### operator logs (tail 80)"
  operator_logs 80 2>&1 | sed 's/^/  /' || true
}

# ---- operator status ------------------------------------------------------
rc_json() { kc get restatecluster restate -o json 2>/dev/null || true; }
observed() { rc_json | jq -r '.status.observed.logReplication // empty'; }
synced_reason() {
  rc_json | jq -r '.status.conditions[]? | select(.type == "LogReplicationSynced") | .reason'
}
synced_reason_is() { [[ "$(synced_reason)" == "$1" ]]; }
synced_at() { synced_reason_is LogReplicationSynced && [[ "$(observed)" == "$1" ]]; }

set_log_replication() {
  kc patch restatecluster restate --type=merge -p "{\"spec\":{\"cluster\":{\"logReplication\":$1}}}" >/dev/null
}

set_storage_state() {
  kc -n "$RESTATE_NS" exec restate-0 -- restatectl nodes set-storage-state \
    --nodes "$1" --storage-state "$2" --yes >/dev/null || die "could not set $1 $2"
}

# Change log replication to N while an invocation is in flight, then assert
# Restate's view, that Greeter answers, and that the invocation completed.
# A node held read-only by the previous scenario is restored only once the
# invocation is in flight, so the change it releases happens under it.
HELD_NODE=""
change_with_inflight() {
  local n="$1" what="$2" start
  start_inflight
  set_log_replication "$n"
  if [[ -n "$HELD_NODE" ]]; then set_storage_state "$HELD_NODE" read-write; HELD_NODE=""; fi
  if wait_until "LogReplicationSynced at ${n}" 180 synced_at "$n" && config_is "$n"; then
    pass "Restate reports log replication {node: ${n}}"
  else
    fail "reason '$(synced_reason)', Restate at $(config_log_replication)"
  fi
  start=$(date +%s)
  if wait_until "every log at {node: ${n}}" 300 all_logs_at "$n"; then
    pass "every log reconfigured to {node: ${n}} ($(( $(date +%s) - start ))s after the change)"
  else
    fail "logs not all at {node: ${n}}: $(rctl logs list)"
  fi
  greet_answers && pass "Greeter answers after the ${what}" || fail "Greeter does not answer after the ${what}"
  inflight_completed \
    && pass "the invocation in flight across the ${what} completed" \
    || fail "the invocation in flight did not complete: $(cat "$INFLIGHT_FILE")"
}

# The API server rejects the manifest or patch; the message names the field.
rejected() {
  local out
  if out="$("$@" 2>&1)"; then return 1; fi
  grep -q logReplication <<<"$out"
}

# ---- setup ----------------------------------------------------------------
require_tools
create_kind_cluster
install_crds
# The operator holds its readiness until every controller's CRD is served.
kc apply --server-side -f "${REPO_ROOT}/crd/restatecloudenvironments.yaml"
build_and_load_images
deploy_operator

cluster_manifest() {
  cat <<YAML
apiVersion: restate.dev/v1
kind: RestateCluster
metadata:
  name: restate
spec:
  cluster:
    autoProvision: true
    logReplication: $2
  compute:
    replicas: $1
    image: ${RESTATE_IMAGE}
    resources:
      requests: {cpu: 100m, memory: 256Mi}
  storage:
    storageRequestBytes: 1073741824
  config: |
    roles = ["worker", "admin", "log-server", "metadata-server", "http-ingress"]
    auto-provision = false
    default-num-partitions = 4

    [metadata-client]
    addresses = ["http://restate-cluster:5122/"]
YAML
}

# ===========================================================================
step "Scenario: replicas below 2 * logReplication - 1 is rejected"
if rejected kc apply --server-side --dry-run=server -f - < <(cluster_manifest 2 2); then
  pass "the API server rejected 2 replicas at log replication 2"
else
  fail "the API server accepted 2 replicas at log replication 2"
fi

# ===========================================================================
step "Scenario: provision three nodes at log replication 1 (${RESTATE_IMAGE})"
cluster_manifest 3 1 | kc apply --server-side -f - >/dev/null
for i in 0 1 2; do
  wait_until "restate-${i} pod to exist" 180 kc -n "$RESTATE_NS" get pod "restate-${i}" \
    || die "restate-${i} was never created"
  kc -n "$RESTATE_NS" wait --for=condition=Ready "pod/restate-${i}" --timeout=300s \
    || die "restate-${i} did not become ready"
done
port_forward_restate

if wait_until "Restate to report log replication 1" 180 config_is 1 \
   && wait_until "every log at {node: 1}" 180 all_logs_at 1; then
  pass "Restate provisioned at log replication 1, every log at {node: 1}"
else
  fail "Restate reports $(config_log_replication); logs: $(rctl logs list)"
fi
wait_until "LogReplicationSynced at 1" 120 synced_at 1 \
  && pass "status reports observed 1, LogReplicationSynced" \
  || fail "status: observed '$(observed)', reason '$(synced_reason)'"

kc -n "$APP_NS" apply -f - >/dev/null <<YAML
apiVersion: restate.dev/v1beta1
kind: RestateDeployment
metadata:
  name: ${RD_NAME}
spec:
  replicas: 1
  selector:
    matchLabels:
      app: ${RD_NAME}
  restate:
    register:
      cluster: restate
  template:
    metadata:
      labels:
        app: ${RD_NAME}
    spec:
      containers:
        - name: service
          image: ${GREETER_IMAGE}
          imagePullPolicy: Never
          ports:
            - name: h2c
              containerPort: 9080
          resources:
            requests: {cpu: 50m, memory: 64Mi}
YAML
wait_until "Greeter to answer" 240 greet_answers \
  && pass "Greeter answers through the ingress" \
  || die "Greeter never answered; nothing below can be asserted"

# ===========================================================================
step "Scenario: a log-server that is not read-write holds a raise"
SERVER_VERSION="$(curl -sS "localhost:${ADMIN_PORT}/version" 2>/dev/null | jq -r '.version // "unknown"' 2>/dev/null || echo unknown)"
info "Restate server version: ${SERVER_VERSION}"
if [[ "$(printf '%s\n' 1.8.2 "${SERVER_VERSION%%-*}" | sort -V | head -n1)" != 1.8.2 ]]; then
  warn "Restate ${SERVER_VERSION} reports no storage state through GetIdent; skipped"
else
  HELD_NODE="$(node_id restate-2)"
  set_storage_state "$HELD_NODE" read-only
  set_log_replication 2
  if wait_until "LogReplicationChangeBlocked" 120 synced_reason_is LogReplicationChangeBlocked \
     && config_is 1; then
    pass "the raise is held while ${HELD_NODE} is read-only; Restate still at {node: 1}"
  else
    fail "reason '$(synced_reason)', Restate at $(config_log_replication)"
  fi
fi

# ===========================================================================
step "Scenario: raise to 2 with an invocation in flight"
change_with_inflight 2 raise

# ===========================================================================
step "Scenario: a decrease is rejected"
if rejected kc patch restatecluster restate --type=merge \
     -p '{"spec":{"cluster":{"logReplication":1}}}' --dry-run=server; then
  pass "the API server rejected lowering log replication to 1"
else
  fail "the API server accepted lowering log replication to 1"
fi

# ===========================================================================
step "Scenario: with the field unset, status still reports Restate's value"
kc patch restatecluster restate --type=json -p '[{"op":"remove","path":"/spec/cluster/logReplication"}]' >/dev/null
if wait_until "LogReplicationAtSafeMaximum" 120 synced_reason_is LogReplicationAtSafeMaximum \
   && [[ "$(observed)" == 2 ]]; then
  pass "observed 2, at the safe maximum for three log-servers"
else
  fail "observed '$(observed)', reason '$(synced_reason)'"
fi
config_is 2 && pass "Restate left at {node: 2}" || fail "Restate at $(config_log_replication)"

# ===========================================================================
e2e_results
