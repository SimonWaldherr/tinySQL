const assert = require('node:assert/strict');
const { readFileSync } = require('node:fs');
const { test } = require('node:test');
const vm = require('node:vm');
const { gzipSync } = require('node:zlib');

const workerScript = readFileSync(require.resolve('./wasm-worker.js'), 'utf8');
const emptyWasm = Uint8Array.of(0, 97, 115, 109, 1, 0, 0, 0);
const workerURL = 'https://example.test/tinySQL/wasm-worker.js';

async function startWorker(fetchResponse, { streaming = true, config = {} } = {}) {
    const calls = [];
    const scope = { location: new URL(workerURL) };
    const completed = new Promise((resolve, reject) => {
        scope.postMessage = ({ type, error }) => {
            if (type === 'ready') resolve();
            if (type === 'init-error' || type === 'fatal') reject(new Error(error.message));
        };
    });
    const wasm = {
        instantiate(bytes, imports) {
            calls.push('buffer');
            return WebAssembly.instantiate(bytes, imports);
        },
    };
    if (streaming) {
        wasm.instantiateStreaming = (response, imports) => {
            calls.push('stream');
            return WebAssembly.instantiateStreaming(response, imports);
        };
    }
    vm.runInNewContext(workerScript, {
        self: scope, console: { info() {} }, performance, setTimeout, URL, Response, DecompressionStream,
        WebAssembly: wasm,
        async fetch(url) {
            const resolved = new URL(url, workerURL);
            calls.push(resolved.pathname + resolved.search);
            return fetchResponse(resolved);
        },
        importScripts(url) {
            calls.push(url);
            scope.Go = class {
                importObject = {};
                run() {
                    scope.executeQuery = () => {};
                    return new Promise(() => {});
                }
            };
        },
    });
    scope.onmessage({ data: { type: 'init', config } });
    await completed;
    return calls;
}

test('starts compressed startup before loading Go and preserves the asset query string', async () => {
    const calls = await startWorker(() => new Response(gzipSync(emptyWasm)), {
        config: { wasmUrl: 'query_files.wasm?v=demo' },
    });
    assert.deepEqual(calls, ['/tinySQL/query_files.wasm.gz?v=demo', 'wasm_exec.js', 'stream']);
});

test('keeps the compressed download when WASM streaming is unavailable', async () => {
    const calls = await startWorker(() => new Response(gzipSync(emptyWasm)), { streaming: false });
    assert.deepEqual(calls, ['/tinySQL/query_files.wasm.gz', 'wasm_exec.js', 'buffer']);
});

test('uses a single raw download on compressed fallback with generic MIME headers', async () => {
    const failures = [
        [() => new Response(null, { status: 404 }), []],
        [() => new Response('invalid gzip'), ['stream']],
        [() => { throw new Error('fetch failed'); }, []],
    ];
    for (const [failedResponse, compressedCalls] of failures) {
        const calls = await startWorker(url => url.pathname.endsWith('.gz')
            ? failedResponse()
            : new Response(emptyWasm, { headers: { 'Content-Type': 'application/octet-stream' } }));
        assert.deepEqual(calls, ['/tinySQL/query_files.wasm.gz', 'wasm_exec.js',
            ...compressedCalls, '/tinySQL/query_files.wasm', 'buffer']);
    }
});

test('fetches raw WASM only once when compressed startup is disabled', async () => {
    const calls = await startWorker(() => new Response(emptyWasm, { headers: { 'Content-Type': 'application/octet-stream' } }),
        { config: { preferCompressed: false } });
    assert.deepEqual(calls, ['/tinySQL/query_files.wasm', 'wasm_exec.js', 'buffer']);
});
