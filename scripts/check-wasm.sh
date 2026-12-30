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
for target in wasm_browser wasm_node; do
    for profile in full minimal; do
        tags=""
        excluded='golang[.]org/x/text/.*|golang[.]org/x/crypto/(argon2|blake2b)|github[.]com/SimonWaldherr/tinySQL'
        if [[ "$profile" == minimal ]]; then
            tags=tinysql_minimal
            excluded+='|net/http|crypto/tls|html/template|gopkg[.]in/yaml[.]v3|github[.]com/pelletier/go-toml/v2|github[.]com/SimonWaldherr/tinySQL/(internal/)?driver'
        fi
        deps="$(GOOS=js GOARCH=wasm go list -tags="$tags" -deps "./cmd/$target")"
        if forbidden="$(printf '%s\n' "$deps" | grep -E "^($excluded)$")"; then
            echo "$target ($profile) retains excluded dependencies: $forbidden" >&2
            exit 1
        fi
        output="$wasm_tmp/$target-$profile.wasm"
        GOOS=js GOARCH=wasm go build -tags="$tags" -trimpath -buildvcs=false -ldflags='-s -w' -o "$output" "./cmd/$target"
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
