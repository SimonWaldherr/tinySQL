const { test } = require('node:test');
const assert = require('node:assert/strict');
const { createHarness } = require('./editor-highlight-harness.cjs');

test('autocomplete scans back from the caret using textarea offsets', () => {
    const { editor, sandbox } = createHarness();
    const prefix = "SELECT '😀',\n";
    const token = '"table_1".$field';
    editor.value = prefix + token + ' FROM table_1';
    editor.selectionStart = prefix.length + token.length;
    const context = sandbox.getAutocompleteContext(editor);
    assert.equal(context.token, token);
    assert.equal(context.rangeStart, prefix.length);
    assert.equal(context.rangeEnd, editor.selectionStart);
    editor.selectionStart = prefix.length;
    assert.equal(sandbox.getAutocompleteContext(editor).token, '');
});

test('suggestions retain category order and deduplicate within a category', () => {
    const { sandbox } = createHarness();
    sandbox.currentTables = [{ name: 'select', columns: ['Select', 'SELECT', 'price'] }];
    sandbox.window._virtualTables = [{ name: 'select_virtual' }];
    sandbox.pendingClientTables = { cart: [{ select: 1, product: 2 }] };
    const suggestions = token => Array.from(sandbox.buildAutocompleteSuggestions(token), item => [item.label, item.detail]);
    assert.deepEqual(suggestions('sel'), [
        ['SELECT', 'SQL keyword'], ['select', 'table'], ['select_virtual', 'table'],
        ['Select', 'column'], ['select.Select', 'table.column'], ['select.price', 'table.column'],
    ]);
    assert.deepEqual(suggestions('"cart".PRO'), [['cart.product', 'table.column']]);
    assert.deepEqual(suggestions('select.'), [['select.Select', 'table.column'], ['select.price', 'table.column']]);
    assert.deepEqual(suggestions(''), []);
});

test('qualified suggestions match case-insensitively and only read the named table', () => {
    const { sandbox } = createHarness();
    sandbox.currentTables = [
        { name: 'other', get columns() { assert.fail('unrelated table'); } },
        { name: 'Sales', columns: ['OrderID', 'Total'] },
    ];
    sandbox.pendingClientTables = { cart: [{ Product: 1 }] };
    const names = token => Array.from(sandbox.buildAutocompleteSuggestions(token), item => item.insertText);
    assert.deepEqual(names('SALES.or'), ['Sales.OrderID']);
    assert.deepEqual(names('"Cart".PRO'), ['cart.Product']);
});

test('autocomplete stops reading columns once 20 distinct suggestions match', () => {
    const { sandbox } = createHarness();
    const columns = Array.from({ length: 20 }, (_, i) => `field_${i}`);
    sandbox.currentTables = [
        { name: 'a', columns: ['FIELD_0', ...columns] },
        { name: 'b', get columns() { assert.fail('unnecessary schema read'); } },
    ];
    const items = sandbox.buildAutocompleteSuggestions('field_');
    assert.equal(items.length, 20);
    assert.equal(items[0].insertText, 'FIELD_0');
    assert.equal(items[19].insertText, 'field_19');
});

test('arrow keys move through Ctrl+Space options without rebuilding the list', () => {
    const { editor, elements, sandbox } = createHarness();
    editor.setAttribute = editor.focus = () => {};
    let writes = 0;
    let saves = 0;
    sandbox.scheduleEditorStateSave = () => { saves++; };
    const children = Array.from({ length: 20 }, () => ({
        classList: { add() {}, remove() {} },
        setAttribute(name, value) { this[name] = value; },
        scrollIntoView() {},
    }));
    elements.autocompletePanel = {
        children, classList: { add() {}, remove() {} }, setAttribute() {},
        set innerHTML(html) { writes++; },
    };
    sandbox.updateAutocompleteSuggestions(true);
    sandbox.moveAutocompleteSelection(-1);
    assert.equal(children[19]['aria-selected'], 'true');
    sandbox.moveAutocompleteSelection(1);
    assert.equal(children[19]['aria-selected'], 'false');
    assert.equal(children[0]['aria-selected'], 'true');
    assert.equal(writes, 1);
    sandbox.acceptAutocompleteSuggestion(0);
    assert.equal(editor.value, 'SELECT');
    assert.match(elements.sqlHighlight.innerHTML, /sql-token keyword/);
    assert.equal(saves, 1);
});
