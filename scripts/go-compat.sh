#!/usr/bin/env bash
# Interop against every release of the Go reference, both ways: this
# library's client against each release's server, and each release's client
# against this library's server.
#
#   scripts/go-compat.sh [build-dir] [version...]
#
# build-dir (default: build) must hold tests/pollmux_tests and
# tools/pollmux-testserver. Versions default to every release from v0.1.0.
set -euo pipefail

root=$(cd "$(dirname "$0")/.." && pwd)
build=$(cd "${1:-$root/build}" && pwd)
shift || true
versions=("$@")
if [ ${#versions[@]} -eq 0 ]; then
  versions=(v0.1.0 v0.1.1 v0.1.2 v0.1.3 v0.1.4 v0.1.5 v0.1.6 v0.2.0 v0.2.1 v0.2.2 v0.2.3 v0.2.4 v0.2.5 v0.2.6)
fi
tests="$build/tests/pollmux_tests"
cppserver="$build/tools/pollmux-testserver"
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

# Prints 1 when version $1 >= $2.
at_least() { [ "$(printf '%s\n%s\n' "$2" "$1" | sort -V | head -1)" = "$2" ] && echo 1 || echo 0; }

failures=()

run_cpp_server() {
  local log=$work/server.log
  "$cppserver" "$@" >"$work/server.out" 2>"$log" &
  server_pid=$!
  for _ in $(seq 100); do
    grep -q '^LISTEN ' "$work/server.out" 2>/dev/null && break
    sleep 0.05
  done
  server_url=$(awk '/^LISTEN /{print $2; exit}' "$work/server.out")
}

for v in "${versions[@]}"; do
  echo "=== $v"
  dir=$work/$v
  mkdir -p "$dir"
  cp "$root"/tests/interop/go-compat/*.go "$dir"
  tags=()
  [ "$(at_least "$v" v0.1.4)" = 1 ] && tags+=(ws)
  [ "$(at_least "$v" v0.2.0)" = 1 ] && tags+=(resume)
  (
    cd "$dir"
    go mod init compat >/dev/null 2>&1
    go get "github.com/DiamondGo/pollmux@$v" >/dev/null 2>&1
    go mod tidy >/dev/null 2>&1
    go build -tags "$(IFS=,; echo "${tags[*]-}")" -o go-compat .
  )
  bin=$dir/go-compat

  # Which transports this release's server offers, as the client tests name them.
  # Known server bugs every client hits, fixed in the next release:
  # - v0.1.0 ends a stream poll on a closed session with End, not Gone, so
  #   no client can notice a server-side close there.
  # - v0.1.2 has streamed upload but not the probe, and takes the probe's
  #   filler for session data: clients must skip the probe against it.
  # - v0.2.1 can leave an idle WebSocket attachment that never detaches, so
  #   resume answers 503 until the grace runs out.
  variants=batch
  skip=
  case $v in
    v0.1.0) variants+=,stream-download; skip=client_server_closes:stream-download ;;
    v0.1.1) variants+=,stream-download ;;
    v0.1.2) variants+=,stream-no-probe ;;
    *) variants+=,stream ;;
  esac
  [ "$v" = v0.2.1 ] && skip=client_resume_after_cuts:resume-websocket
  [ "$(at_least "$v" v0.1.4)" = 1 ] && variants+=,websocket
  [ "$(at_least "$v" v0.2.0)" = 1 ] && variants+=,resume-stream,resume-websocket
  [ "$(at_least "$v" v0.2.3)" = 1 ] && variants+=,resume-batch

  echo "--- C++ client -> Go $v server ($variants)"
  if ! POLLMUX_TESTSERVER="$bin server" POLLMUX_TESTSERVER_SKIP="$skip" POLLMUX_TESTSERVER_VARIANTS="$variants" "$tests" client_ \
      >"$work/client.log" 2>&1; then
    grep -vE '^WARN' "$work/client.log" | tail -20 || true
    failures+=("C++ client -> Go $v")
  fi

  echo "--- Go $v client -> C++ server"
  prefs=("" "-stream")
  [ "$(at_least "$v" v0.1.4)" = 1 ] && prefs+=("-websocket")
  [ "$(at_least "$v" v0.2.0)" = 1 ] && prefs+=("-resume -stream" "-resume -websocket")
  [ "$(at_least "$v" v0.2.3)" = 1 ] && prefs+=("-resume")
  for mode in raw yamux; do
    smode=raw
    [ $mode = yamux ] && smode=yamux-echo
    run_cpp_server -mode $smode -poll-mode stream -websocket -resume
    for p in "${prefs[@]}"; do
      # shellcheck disable=SC2086
      if out=$("$bin" client -url "$server_url" -mode $mode $p 2>&1); then
        echo "  $mode ${p:-batch}: ok"
      else
        echo "  $mode ${p:-batch}: $out"
        failures+=("Go $v client ($mode ${p:-batch}) -> C++")
      fi
    done
    kill "$server_pid" 2>/dev/null || true
    wait "$server_pid" 2>/dev/null || true
  done
done

if [ ${#failures[@]} -gt 0 ]; then
  printf 'FAILED: %s\n' "${failures[@]}"
  exit 1
fi
echo "all passed"
