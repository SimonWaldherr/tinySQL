const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const test = require('node:test');
const vm = require('node:vm');

const script = fs.readFileSync(path.join(__dirname, 'tiles-demo-bavaria.js'), 'utf8');
const definitions = script.slice(0, script.indexOf('\nmain().catch('));

function pendingWasm() {
    let resolve, reject;
    const promise = new Promise((success, failure) => { resolve = success; reject = failure; });
    return { promise, resolve, reject };
}

function demo(wasm, snapshot) {
    const calls = [];
    const frames = [];
    const metadata = { appendChild() {} };
    const counters = { appendChild() {} };
    const note = {};
    let downloadSignal;
    let lastStatus;
    function query(sql) {
        calls.push(sql);
        if (sql.includes('tiles_metadata')) {
            return { success: true, rows: [{ name: 'minzoom', value: '4' }, { name: 'maxzoom', value: '9' }] };
        }
        if (sql.includes('GROUP BY zoom_level')) {
            return { success: true, rows: [{ zoom_level: 4, n: 1 }, { zoom_level: 9, n: 7 }] };
        }
        if (sql === 'SELECT TILE_COUNT(9) AS possible') {
            return { success: true, rows: [{ possible: 262144 }] };
        }
        throw new Error('unexpected SQL: ' + sql);
    }
    const sandbox = vm.createContext({
        AbortController,
        Go: class {
            run() { calls.push('WASM ready'); }
        },
        fetch(url, { signal }) {
            calls.push(url);
            downloadSignal = signal;
            return snapshot(signal);
        },
        requestAnimationFrame(fn) { frames.push(fn); },
        window: {
            executeQuery: query,
            importDatabase(text) {
                calls.push('import ' + text);
                return { success: true };
            },
        },
        document: {
            querySelector() { return metadata; },
            createElement() { return { appendChild() {} }; },
            getElementById(id) { return id === 'zoomHistogram' ? counters : note; },
        },
        hooks: {
            loadWasm() { calls.push('start WASM'); return wasm; },
            showStatus(text, state) { lastStatus = { text, state }; },
            createMap({ minZoom, maxZoom }) { calls.push(`map ${minZoom}–${maxZoom}`); },
            query,
        },
    });
    vm.runInContext(definitions + `
        registerTinySQLProtocol = () => {};
        instantiateWasm = hooks.loadWasm;
        setStatus = hooks.showStatus;
        initMap = hooks.createMap;
        runSQL = hooks.query;
    `, sandbox);
    return {
        start: () => vm.runInContext('main()', sandbox),
        calls,
        frames,
        note,
        get status() { return lastStatus; },
        get downloadSignal() { return downloadSignal; },
    };
}

test('Bavaria fetches its snapshot while WASM initializes and defers the histogram', async () => {
    const wasm = pendingWasm();
    const fixture = demo(wasm.promise, async () => ({ ok: true, text: async () => '  snapshot\n' }));
    const startup = fixture.start();
    assert.deepEqual(fixture.calls, ['bavaria-snapshot.b64', 'start WASM']);
    wasm.resolve({});
    await startup;
    assert.deepEqual(fixture.calls.slice(2), [
        'WASM ready', 'import snapshot', 'SELECT name, value FROM tiles_metadata ORDER BY name', 'map 4–9',
    ]);
    assert.equal(fixture.status.state, 'ready');
    assert.equal(fixture.frames.length, 1);
    fixture.frames.shift()();
    assert.equal(fixture.calls.length, 6);
    fixture.frames.shift()();
    assert.deepEqual(fixture.calls.slice(6), [
        'SELECT zoom_level, COUNT(*) AS n FROM tiles GROUP BY zoom_level ORDER BY zoom_level',
        'SELECT TILE_COUNT(9) AS possible',
    ]);
    assert.match(fixture.note.textContent, /^8 tiles stored/);
});

test('Bavaria cancels the snapshot download if WASM fails', async () => {
    const wasm = pendingWasm();
    const fixture = demo(wasm.promise, (signal) => new Promise((_, reject) => {
        signal.addEventListener('abort', () => reject(signal.reason), { once: true });
    }));
    const startup = fixture.start();
    wasm.reject(new Error('compile failed'));
    await startup;
    assert.equal(fixture.downloadSignal.aborted, true);
    assert.match(fixture.status.text, /Failed to load WASM: compile failed/);
    assert.equal(fixture.frames.length, 0);
});

test('Bavaria reports a snapshot error that arrives before WASM is ready', async () => {
    const wasm = pendingWasm();
    const fixture = demo(wasm.promise, async () => ({ ok: false, status: 404 }));
    const startup = fixture.start();
    await new Promise(setImmediate);
    wasm.resolve({});
    await startup;
    assert.equal(fixture.status.state, 'error');
    assert.match(fixture.status.text, /same-origin tileset snapshot \(HTTP 404\)/);
    assert.equal(fixture.frames.length, 0);
});
