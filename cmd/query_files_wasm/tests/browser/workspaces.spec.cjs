const { test: base, expect } = require('@playwright/test');
const CORRUPT_SNAPSHOT = 'not a tinySQL snapshot';

const test = base.extend({
    page: async ({ page, context, baseURL }, use) => {
        const errors = [];
        page.on('pageerror', error => errors.push(error.message));
        // CSV/JSON and the normal table view need no optional CDN libraries.
        // Block them so these tests also run without third-party services.
        await context.route('**/*', route => new URL(route.request().url()).origin === baseURL
            ? route.continue() : route.abort());
        await use(page);
        expect(errors, 'uncaught browser errors').toEqual([]);
    },
});

async function ready(page) {
    await expect(page.locator('#executeBtn')).toBeEnabled();
    await expect(page.locator('#workspaceSelect')).toBeEnabled();
    const launch = page.getByRole('button', { name: 'Open browser studio', exact: true });
    if (await launch.isVisible()) await launch.click();
}

test.beforeEach(async ({ page }) => {
    await page.goto('/');
    await page.getByRole('button', { name: 'Open browser studio', exact: true }).click();
    await ready(page);
});

async function importFiles(page, files) {
    await page.locator('#fileInput').setInputFiles(files.map(([name, text]) => ({
        name, mimeType: 'text/plain', buffer: Buffer.from(text),
    })));
    await expect(page.locator('#fileInput')).toHaveValue('');
    // The status bar is also updated by asynchronous table refreshes. The
    // input is reset only after the import handler has finished.
    for (const [name] of files) {
        await expect(page.locator(`[data-table-name="${name.replace(/\.[^.]+$/, '')}"]`)).toBeVisible();
    }
}

async function query(page, sql, expected) {
    await page.getByRole('textbox', { name: 'SQL query editor' }).fill(sql);
    await page.getByRole('button', { name: 'Execute SQL query', exact: true }).click();
    await expect(page.locator('#resultsContainer .result-table tbody tr')).toHaveCount(expected.length);
    await expect(page.locator('#resultsContainer .result-table tbody td:not(.row-num-col)')).toHaveText(expected.flat());
    await expect(page.locator('#resultsContainer')).toHaveAttribute('aria-busy', 'false');
}

async function workspace(page, id) {
    return page.evaluate(async id => {
        const store = new TinySQLWorkspaceStorage.WorkspaceStorage();
        try {
            await store.open();
            return await store.getWorkspace(id);
        } finally {
            await store.close();
        }
    }, id);
}

async function saved(page, id, backend = 'indexeddb') {
    await expect.poll(async () => {
        const current = await workspace(page, id);
        return Boolean(current.currentGeneration && current.sizeBytes > 0 && current.backend === backend);
    }, { message: `workspace snapshot committed to ${backend}`, timeout: 30_000 }).toBe(true);
    return workspace(page, id);
}

async function corruptSnapshot(page, id) {
    return page.evaluate(async ({ id, corruptText }) => {
        const store = new TinySQLWorkspaceStorage.WorkspaceStorage();
        try {
            await store.open();
            const broken = await store.saveWorkspace(id, new TextEncoder().encode(corruptText), {
                format: 'tinysql-gob', keepGenerations: 3,
            });
            return broken.currentGeneration;
        } finally {
            await store.close();
        }
    }, { id, corruptText: CORRUPT_SNAPSHOT });
}

test('imports CSV and JSONL through the file input and queries their values', async ({ page }) => {
    await importFiles(page, [
        ['people.csv', 'id,name\r\n1,"Müller, Zoë"\r\n2,O\'Hara\r\n'],
        ['events.jsonl', '{"id":1,"note":"it\'s {color:blue}"}\n{"id":2,"note":"Grüße"}\n'],
    ]);
    await expect(page.locator('[data-table-name="people"]')).toBeVisible();
    await expect(page.locator('[data-table-name="events"]')).toBeVisible();
    await query(page, 'SELECT id, name FROM people ORDER BY id', [['1', 'Müller, Zoë'], ['2', "O'Hara"]]);
    await query(page, 'SELECT id, note FROM events ORDER BY id', [['1', "it's {color:blue}"], ['2', 'Grüße']]);
});

test('accepts a keyboard suggestion at an empty caret', async ({ page }) => {
    const editor = page.getByRole('textbox', { name: 'SQL query editor' });
    await editor.fill('');
    await editor.press('Control+Space');
    const active = page.locator('#autocompletePanel [aria-selected="true"] strong');
    await expect(active).toHaveText('SELECT');
    await editor.press('ArrowDown');
    await expect(active).toHaveText('FROM');
    await editor.press('Enter');
    await expect(editor).toHaveValue('FROM');
    await expect(page.locator('#autocompletePanel')).toBeHidden();
    await expect(page.locator('#sqlHighlight .keyword')).toHaveText('FROM');
});

test('exports all streamed rows and sorts and filters across pages', async ({ page }) => {
    const records = Array.from({ length: 270 }, (_, i) => ({ id: 270 - i, label: `Reihe <&> ${i}` }));
    await importFiles(page, [['items.json', JSON.stringify(records)]]);
    await page.locator('#queryEditor').fill('SELECT id, label FROM items');
    await page.locator('#executeBtn').click();
    const first = page.locator('.result-table tbody tr:first-child td:not(.row-num-col)');
    await expect(first).toHaveText(['270', 'Reihe <&> 0']);
    await expect(page.locator('#resultsContainer')).toHaveAttribute('aria-busy', 'false');
    await page.locator('#resultsExportTrigger').click();
    const download = page.waitForEvent('download');
    await page.getByRole('menuitem', { name: 'JSON', exact: true }).click();
    const file = await (await download).path();
    const data = await require('node:fs/promises').readFile(file, 'utf8');
    expect(JSON.parse(data)).toEqual(records);

    await page.locator('.column-sort-button[data-col="id"]').click();
    await expect(first).toHaveText(['1', 'Reihe <&> 269']);
    await page.locator('.result-pagination').getByText('Next').click();
    await expect(first).toHaveText(['101', 'Reihe <&> 169']);
    await page.locator('#resultFilterInput').fill('REIHE <&> 120');
    await expect(first).toHaveText(['150', 'Reihe <&> 120']);
    await expect(page.locator('.result-table tbody tr')).toHaveCount(1);
});

test('loads file parsers only when needed and retries a failed load', async ({ page }) => {
    const requests = [];
    const parserRequests = () => page.evaluate(() => performance.getEntriesByType('resource')
        .filter(entry => /cdn\.jsdelivr\.net\/npm\/(xlsx|shpjs)@/.test(entry.name))
        .map(entry => entry.name));
    expect(await parserRequests()).toEqual([]);
    await query(page, 'SELECT 1 AS ready', [['1']]);
    expect(await parserRequests()).toEqual([]);

    let excelRequests = 0;
    await page.route('https://cdn.jsdelivr.net/npm/xlsx@*/dist/xlsx.full.min.js', route => {
        requests.push('excel');
        if (++excelRequests === 1) return route.abort();
        return route.fulfill({ contentType: 'text/javascript', body: `
            globalThis.XLSX = {
                read: () => ({SheetNames: ['SheetOne'], Sheets: {SheetOne: {}}}),
                utils: {
                    sheet_to_json: () => [{value: 'from workbook'}],
                    aoa_to_sheet: () => ({}),
                    book_new: () => ({}),
                    book_append_sheet: () => {},
                },
                write: () => Uint8Array.from([80, 75]),
            };
        ` });
    });
    await page.route('https://cdn.jsdelivr.net/npm/shpjs@*/dist/shp.min.js', route => {
        requests.push('shapefile');
        return route.fulfill({ contentType: 'text/javascript', body: `
            globalThis.shp = async () => ({
                type: 'FeatureCollection', fileName: 'sample_shape',
                features: [{type: 'Feature', properties: {label: 'marker'},
                            geometry: {type: 'Point', coordinates: [11.57, 48.13]}}],
            });
        ` });
    });
    page.on('dialog', dialog => dialog.dismiss());
    const input = page.locator('#fileInput');
    const workbook = {name: 'demo.xlsx', mimeType: 'application/octet-stream', buffer: Buffer.from('stub')};
    await input.setInputFiles(workbook);
    await expect(page.locator('#statusText')).toHaveText('Excel import failed');
    await expect(input).toHaveValue('');
    await page.locator('#resultsExportTrigger').click();
    const download = page.waitForEvent('download');
    await page.getByRole('menuitem', {name: 'Excel (.xlsx, page)'}).click();
    expect((await download).suggestedFilename()).toBe('query_results.xlsx');
    await input.setInputFiles(workbook);
    await expect(page.locator('#statusText')).toHaveText('Excel file imported: 1 sheet(s)');
    await expect(input).toHaveValue('');
    await query(page, 'SELECT value FROM sheetone', [['from workbook']]);
    await input.setInputFiles({...workbook, name: 'demo.zip'});
    await expect(page.locator('#statusText')).toContainText('1 layer(s)');
    await query(page, 'SELECT label FROM sample_shape', [['marker']]);
    expect(requests).toEqual(['excel', 'excel', 'shapefile']);
});

test('starts without chart assets and retries a failed Pivot & Charts load', async ({ page }) => {
    const requests = [];
    let gridRequests = 0;
    await page.route('https://simonwaldherr.github.io/vanillagrid.js/*', route => {
        const file = new URL(route.request().url()).pathname.split('/').pop();
        requests.push(file);
        if (file.endsWith('.css')) return route.fulfill({ contentType: 'text/css', body: '/* test stylesheet */' });
        if (file === 'vg-pivot-d3.js') {
            return route.fulfill({ contentType: 'text/javascript', body: 'window.testChartGridReady = typeof window.VanillaGrid === "function";' });
        }
        if (++gridRequests === 1) return route.abort();
        return route.fulfill({ contentType: 'text/javascript', body: `
            window.VanillaGrid = class {
                constructor(selector, options) {
                    document.querySelector(selector).textContent = options.data.map(row => row.ready).join(',');
                }
            };
        ` });
    });

    await page.reload();
    await ready(page);
    await query(page, 'SELECT 42 AS ready', [['42']]);
    expect(requests).toEqual([]);

    const pivot = page.getByRole('button', { name: 'Pivot & Charts', exact: true });
    await pivot.click();
    await expect(page.getByText('Pivot Grid is unavailable.', { exact: false })).toBeVisible();
    await expect(page.locator('#resultsContainer')).toBeVisible();
    await pivot.click();
    await expect(page.locator('#vanillaGrid')).toHaveText('42');
    expect(await page.evaluate(() => window.testChartGridReady)).toBe(true);
    const expected = ['vanillagrid.css', 'vanillagrid.js', 'vanillagrid.js', 'vg-pivot-d3.css', 'vg-pivot-d3.js'].sort();
    expect(requests.slice().sort()).toEqual(expected);

    await page.getByRole('button', { name: 'Show Table', exact: true }).click();
    await pivot.click();
    await expect(page.locator('#vanillaGrid')).toHaveText('42');
    expect(requests.slice().sort()).toEqual(expected);
});

test('analyzes one selected read-only query without editing the script', async ({ page }) => {
    await importFiles(page, [['people.csv', 'id,name\n1,Alice\n2,Bob\n']]);
    const editor = page.getByRole('textbox', { name: 'SQL query editor' });
    const analyze = page.getByRole('button', { name: 'Analyze SQL query', exact: true });
    const select = 'SELECT name FROM people WHERE id >= 1 ORDER BY name;';
    const script = `${select}\nDELETE FROM people;`;
    const savedHistory = () => page.evaluate(() => localStorage.getItem('tinysql_query_history_v1'));
    const history = await savedHistory();
    await editor.fill(script);
    await editor.evaluate((element, length) => element.setSelectionRange(0, length), select.length);
    await analyze.click();
    await expect(page.locator('#statusText')).toContainText('Analysis completed');
    await expect(page.locator('#resultsContainer .result-table thead')).toContainText('self_ns');
    await expect(page.locator('#resultsContainer .result-table tbody')).toContainText('SORT');
    await expect(editor).toHaveValue(script);

    await editor.evaluate(element => element.setSelectionRange(0, 0));
    await analyze.click();
    await expect(page.locator('#resultsContainer')).toContainText('Query analysis requires a single SELECT statement');
    await editor.fill('DELETE FROM people');
    await analyze.click();
    await expect(page.locator('#resultsContainer')).toContainText('Query analysis requires a single SELECT statement');
    expect(await savedHistory()).toBe(history);
    await query(page, 'SELECT name FROM people ORDER BY id', [['Alice'], ['Bob']]);
});

test('restores an autosaved IndexedDB snapshot after reload', async ({ page }) => {
    const id = await page.locator('#workspaceSelect').inputValue();
    await importFiles(page, [['records.csv', 'id,value\n1,persisted\n2,after reload\n']]);
    await saved(page, id);
    await page.reload();
    await ready(page);
    await expect(page.locator('#workspaceSelect')).toHaveValue(id);
    await query(page, 'SELECT id, value FROM records ORDER BY id', [['1', 'persisted'], ['2', 'after reload']]);
});

test('keeps workspaces isolated when switching immediately after import', async ({ page }) => {
    const first = await page.locator('#workspaceSelect').inputValue();
    await importFiles(page, [['records.csv', 'id,value\n11,first workspace\n']]);
    // Do not wait for autosave: creating/switching must flush pending writes.
    await page.getByRole('button', { name: 'Create workspace', exact: true }).click();
    await page.getByRole('textbox', { name: 'New workspace name' }).fill('Second workspace');
    await page.locator('#workspaceCreateButton').click();
    await expect(page.locator('#statusText')).toHaveText('Created workspace: Second workspace');
    const second = await page.locator('#workspaceSelect').inputValue();
    expect(second).not.toBe(first);
    await expect(page.locator('[data-table-name="records"]')).toHaveCount(0);
    await importFiles(page, [['records.csv', 'id,value\n22,second workspace\n']]);
    await page.getByRole('combobox', { name: 'Select workspace' }).selectOption(first);
    await expect(page.locator('#statusText')).toHaveText('Opened workspace: My workspace');
    await query(page, 'SELECT id, value FROM records', [['11', 'first workspace']]);
    await page.getByRole('combobox', { name: 'Select workspace' }).selectOption(second);
    await expect(page.locator('#statusText')).toHaveText('Opened workspace: Second workspace');
    await query(page, 'SELECT id, value FROM records', [['22', 'second workspace']]);
    await page.reload();
    await ready(page);
    await expect(page.locator('#workspaceSelect')).toHaveValue(second);
    await query(page, 'SELECT id, value FROM records', [['22', 'second workspace']]);
});

test('recovers an older valid snapshot when the newest generation is corrupt', async ({ page }) => {
    const id = await page.locator('#workspaceSelect').inputValue();
    await importFiles(page, [['records.csv', 'id,value\n7,recovered\n']]);
    const good = await saved(page, id);
    const broken = await corruptSnapshot(page, id);
    expect(broken).toBeGreaterThan(good.currentGeneration);
    await page.reload();
    await ready(page);
    await query(page, 'SELECT id, value FROM records', [['7', 'recovered']]);
    expect((await workspace(page, id)).currentGeneration).toBe(good.currentGeneration);
});

test('blocks edits after failed recovery and preserves the corrupt snapshot', async ({ page }) => {
    const id = await page.locator('#workspaceSelect').inputValue();
    const generation = await corruptSnapshot(page, id);
    await page.reload();
    await page.getByRole('button', { name: 'Open browser studio', exact: true }).click();
    await expect(page.locator('#statusText')).toContainText('Saved workspace could not be restored');
    await expect(page.locator('#executeBtn')).toBeDisabled();
    await page.getByRole('button', { name: 'Create workspace', exact: true }).click();
    await page.getByRole('textbox', { name: 'New workspace name' }).fill('Must not be created');
    await page.locator('#workspaceCreateButton').click();
    await expect(page.getByText('Workspaces are still initializing.', { exact: true })).toBeVisible();
    await expect(page.locator('#workspaceSelect option')).toHaveCount(1);
    expect((await workspace(page, id)).currentGeneration).toBe(generation);
    const bytes = await page.evaluate(async id => {
        const store = new TinySQLWorkspaceStorage.WorkspaceStorage();
        try {
            await store.open();
            return Array.from(new Uint8Array((await store.loadWorkspace(id)).snapshot));
        } finally {
            await store.close();
        }
    }, id);
    expect(bytes).toEqual(Array.from(Buffer.from(CORRUPT_SNAPSHOT)));
});

test('restores a large OPFS snapshot after reload', async ({ page }) => {
    test.setTimeout(120_000);
    const id = await page.locator('#workspaceSelect').inputValue();
    const length = 9 * 1024 * 1024;
    await importFiles(page, [['large_payload.csv', `id,body\n7,${'x'.repeat(length)}\n`]]);
    await saved(page, id, 'opfs');
    await page.reload();
    await ready(page);
    await query(page, 'SELECT id, LENGTH(body) AS size FROM large_payload', [['7', String(length)]]);
});
