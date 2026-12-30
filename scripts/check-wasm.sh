#!/usr/bin/env bash
# Validate embedding profiles without overwriting the demo's generated assets.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
command -v node >/dev/null || { echo "node is required for WASM integration checks" >&2; exit 1; }
wasm_tmp="$(mktemp -d "${TMPDIR:-/tmp}/tinysql-wasm-smoke.XXXXXX")"
trap 'rm -rf "$wasm_tmp"' EXIT
wasm_exec="$(go env GOROOT)/lib/wasm/wasm_exec.js"
if [[ ! -f "$wasm_exec" ]]; then
    wasm_exec="$(go env GOROOT)/misc/wasm/wasm_exec.js"
fi
cp "$wasm_exec" "$wasm_tmp/wasm_exec.js"
# Normalization data is generated ahead of time. Only the public Go API
# derives disk keys from passphrases.
core="$(go list -deps .)"
if forbidden="$(printf '%s\n' "$core" | grep -E '^golang[.]org/x/text/')"; then
    echo "Core unexpectedly imports text processing packages: $forbidden" >&2
    exit 1
fi
# Prove that minimal consumers can build with an empty module cache.
# GOWORK=off keeps a local workspace from supplying an extra dependency.
mkdir "$wasm_tmp/modules"
minimal_go() {
    GOOS=js GOARCH=wasm GOWORK=off GOPROXY=off GOMODCACHE="$wasm_tmp/modules" go "$@"
}
external="$(minimal_go list -mod=readonly -tags=tinysql_minimal -deps \
    -f '{{if not .Standard}}{{if not (and .Module .Module.Main)}}{{.ImportPath}}{{end}}{{end}}' \
    . ./cmd/wasm_browser ./cmd/wasm_node)"
if [[ -n "$external" ]]; then
    echo "Minimal WASM must use only tinySQL and the Go standard library: $external" >&2
    exit 1
fi

# Run storage tests in the JS runtime too. Native tests exercise the
# other UUID implementation and always have password support. Pass only
# PATH to stay within the WASM runtime's startup environment buffer.
minimal_go test -c -mod=readonly -tags=tinysql_minimal -o "$wasm_tmp/storage.test" ./internal/storage
env -i PATH="$PATH" "$(dirname "$wasm_exec")/go_js_wasm_exec" "$wasm_tmp/storage.test" \
    -test.run='^Test(UUIDSnapshotCompatibility|UUIDHelpers|MinimalWASMPasswordUnavailable)$'

for target in wasm_browser wasm_node; do
    for profile in full minimal; do
        tags=""
        compiler=go
        excluded='golang[.]org/x/text/.*|golang[.]org/x/crypto/(argon2|blake2b)|github[.]com/SimonWaldherr/tinySQL'
        if [[ "$profile" == minimal ]]; then
            tags=tinysql_minimal
            compiler=minimal_go
            excluded+='|net/http|crypto/tls|html/template|gopkg[.]in/yaml[.]v3|github[.]com/pelletier/go-toml/v2|github[.]com/SimonWaldherr/tinySQL/(internal/)?driver'
        fi
        deps="$(GOOS=js GOARCH=wasm "$compiler" list -mod=readonly -tags="$tags" -deps "./cmd/$target")"
        if forbidden="$(printf '%s\n' "$deps" | grep -E "^($excluded)$")"; then
            echo "$target ($profile) retains excluded dependencies: $forbidden" >&2
            exit 1
        fi
        output="$wasm_tmp/$target-$profile.wasm"
        GOOS=js GOARCH=wasm "$compiler" build -mod=readonly -tags="$tags" -trimpath -buildvcs=false -ldflags='-s -w' -o "$output" "./cmd/$target"
        node scripts/wasm-smoke.js "$output" "$wasm_tmp/wasm_exec.js" "$profile"
    done
    full_size="$(wc -c < "$wasm_tmp/$target-full.wasm")"
    minimal_size="$(wc -c < "$wasm_tmp/$target-minimal.wasm")"
    if (( minimal_size >= full_size )); then
        echo "Minimal $target must be smaller than full ($minimal_size >= $full_size)" >&2
        exit 1
    fi
    echo "$target: full=$full_size bytes; minimal=$minimal_size bytes; saved=$((full_size - minimal_size)) bytes"
done
