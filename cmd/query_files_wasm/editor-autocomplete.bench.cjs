// Compare with: node editor-autocomplete.bench.cjs [path/to/app.js]
// Time context detection and suggestion generation without DOM rendering.
const { createHarness } = require('./editor-highlight-harness.cjs');
const { sandbox, editor } = createHarness(process.argv[2]);

sandbox.currentTables = Array.from({ length: 32 }, (_, i) => ({
    name: `events_${i}`,
    columns: Array.from({ length: 64 }, (_, j) => `field_${i}_${j}`),
}));
for (const token of ['field_', 'events_31.field_', 'unknown']) {
    editor.value = `SELECT ${token}`;
    editor.selectionStart = editor.value.length;
    const times = [];
    for (let i = 0; i < 20; i++) {
        const start = performance.now();
        const context = sandbox.getAutocompleteContext(editor);
        const items = sandbox.buildAutocompleteSuggestions(context.token);
        const elapsed = performance.now() - start;
        if (items.length !== (token === 'unknown' ? 0 : 20)) throw new Error('Unexpected suggestion count');
        if (i >= 5) times.push(elapsed);
    }
    times.sort((a, b) => a - b);
    console.log(`${token}: ${times[7].toFixed(3)} ms median (15 runs)`);
}
