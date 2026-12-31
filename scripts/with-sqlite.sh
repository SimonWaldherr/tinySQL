#!/usr/bin/env bash
# Register the SQLite extension for repository commands without changing
# tracked sources, the caller's workspace or the root module graph.
set -euo pipefail
if (( $# < 2 )); then
    echo "Usage: $0 go <build|run|test|vet> [arguments...]" >&2
    exit 2
fi
unset CDPATH
cd "$(dirname "$0")/.."
work="$(mktemp -d "${TMPDIR:-/tmp}/tinysql-sqlite.XXXXXXXX")"
trap 'rm -rf "$work"' EXIT
root="$PWD"
(cd "$work" && GOWORK=off go work init "$root" "$root/extensions/sqlite")
export GOWORK="$work/go.work"
# Restrict the overlay to this invocation. Tests may launch unrelated Go
# commands from a different directory.
go_cmd="$1"
action="$2"
shift 2
"$go_cmd" "$action" -overlay=extensions/sqlite/testdata/overlay.json "$@"
