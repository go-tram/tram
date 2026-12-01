#!/usr/bin/env bash
# forward.sh CONTEXT NAMESPACE SELECTOR PORT - Forwards localhost:PORT to
# the same port of a ready pod that SELECTOR matches, until it is stopped.
#
# kubectl port-forward stays on the pod it started with: after a rollout it
# keeps listening, and the first connection fails with "lost connection to
# pod". So this script forwards to one pod at a time and moves on to the next
# ready pod when that pod terminates or the forward ends.
set -u
ctx=$1 ns=$2 selector=$3 port=$4

k() { kubectl --context "$ctx" -n "$ns" "$@"; }

pf=''
trap 'exit' INT TERM
trap '[ -n "$pf" ] && kill "$pf" 2>/dev/null' EXIT

# A ready pod that is not terminating.
ready='{{range .items}}{{$pod := .}}{{if not .metadata.deletionTimestamp}}{{range .status.conditions}}{{if and (eq .type "Ready") (eq .status "True")}}{{$pod.metadata.name}}{{"\n"}}{{end}}{{end}}{{end}}{{end}}'

# True while the pod exists and does not terminate.
alive() { [ -z "$(k get pod "$1" -o jsonpath='{.metadata.deletionTimestamp}' 2>/dev/null || echo gone)" ]; }

first=1
while :; do
  pod=$(k get pods -l "$selector" -o go-template="$ready" 2>/dev/null | head -n 1)
  if [ -z "$pod" ]; then
    sleep 1
    continue
  fi
  [ "$first" = 1 ] || echo "localhost:$port now forwards to pod $pod" >&2
  first=0
  # kubectl itself, not the function k: $! must be its PID, to stop it.
  kubectl --context "$ctx" -n "$ns" port-forward "pod/$pod" "$port:$port" >/dev/null 2>&1 &
  pf=$!
  while kill -0 "$pf" 2>/dev/null && alive "$pod"; do sleep 2; done
  kill "$pf" 2>/dev/null
  wait "$pf" 2>/dev/null
  pf=''
done
