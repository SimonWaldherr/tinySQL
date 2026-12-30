#!/usr/bin/env node
// Run each module in its own process: the Go runtime and tinySQL API are global.
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
globalThis.crypto ||= require('node:crypto').webcrypto;
require(path.resolve(process.argv[3]));

function success(result) {
  assert.equal(result.error, undefined, result.error);
  assert.notEqual(result.success, false);
  return result;
}

async function main() {
  const go = new Go();
  const { instance } = await WebAssembly.instantiate(fs.readFileSync(process.argv[2]), go.importObject);
  go.run(instance).catch(error => { console.error(error); process.exit(1); });
  for (let i = 0; i < 100 && !globalThis.tinySQL; i++) {
    await new Promise(resolve => setTimeout(resolve, 10));
  }
  const db = globalThis.tinySQL;
  assert.ok(db, 'WASM API must become ready');
  success(db.open('mem://?tenant=integration'));
  success(db.exec('CREATE TABLE places (name TEXT)'));
  success(db.exec("INSERT INTO places VALUES ('Hôtel'), ('한글'), ('Αθήνα')"));
  for (const [query, name] of [['hotel', 'Hôtel'], ['한글', '한글'], ['Αθη\u0301να', 'Αθήνα']]) {
    const matches = db.query(`SELECT name FROM FTS5_SEARCH('places','${query}',5,'name')`);
    assert.deepEqual(success(matches).rows, [[name]]);
  }
  success(db.exec('CREATE TABLE items (id INT PRIMARY KEY, label TEXT, active BOOL)'));
  for (let id = 0; id < 200; id++) {
    success(db.exec(`INSERT INTO items VALUES (${id}, 'item_${id}', ${id % 2 === 0})`));
  }
  const expected = Array.from({ length: 200 }, (_, id) => [id, `item_${id}`, id % 2 === 0]);
  const result = success(db.query('SELECT id, label, active FROM items ORDER BY id'));
  assert.deepEqual(result.columns, ['id', 'label', 'active']);
  assert.deepEqual(result.rows, expected); // Exercises the bulk result bridge.
  assert.deepEqual(success(db.query(`SELECT SUM((id+1)*2) AS total, AVG((id+1)*2) AS mean,
    COUNT(DISTINCT (id+1)%5) AS kinds, MIN(CAST(id AS FLOAT)+0.5) AS smallest,
    MAX((id+1)*2) AS largest FROM items`)).rows, [[40200, 201, 5, 0.5, 400]]);
  assert.deepEqual(success(db.query('SELECT id FROM items WHERE id = -1')).rows, []);
  assert.deepEqual(success(db.query(`SELECT id,LENGTH(TRIM(label,'item_')) AS score
    FROM items WHERE id<20 ORDER BY score DESC,id DESC LIMIT 5`)).rows,
    [19, 18, 17, 16, 15].map(id => [id, 2]));
  assert.deepEqual(success(db.query("SELECT SUM(LENGTH(TRIM(label,'item_'))) FROM items")).rows, [[490]]);
  for (const predicate of ["TRIM(label,'item_')='1'", "'1'=TRIM(label,'item_')"]) {
    assert.deepEqual(success(db.query(`SELECT id FROM items WHERE ${predicate}`)).rows, [[1]]);
  }
  assert.deepEqual(success(db.query("SELECT COUNT(*) FROM items WHERE TRIM(label,'item_')=TRIM(label,'item_')")).rows, [[200]]);
  assert.deepEqual(success(db.query("SELECT id FROM items WHERE label IN ('item_1','item_2',NULL)")).rows, [[1], [2]]);
  assert.deepEqual(success(db.query("SELECT id FROM items WHERE label NOT IN ('item_1','item_2',NULL)")).rows, []);
  assert.deepEqual(success(db.query(`WITH c AS (SELECT id,active FROM items)
    SELECT c.active AS active,COUNT(*) AS n,SUM(c.id) AS total FROM c
    GROUP BY c.active ORDER BY active`)).rows, [[false, 100, 10000], [true, 100, 9900]]);
  assert.deepEqual(success(db.query(`WITH RECURSIVE c(n) AS (
    SELECT -1 UNION ALL SELECT i.id FROM (SELECT n FROM c WHERE n=-1) seed
    JOIN items i ON 1=1 LIMIT 3 OFFSET 2) SELECT SUM(n),COUNT(*) FROM c`)).rows, [[6, 3]]);
  const compound = success(db.query(`SELECT 1 AS MixedID,'α🙂' AS Label
    UNION SELECT 1 AS OtherID,'α🙂' AS OtherLabel
    UNION ALL SELECT 2 AS LastID,'β' AS LastLabel ORDER BY OtherID`));
  assert.deepEqual(compound.columns, ['MixedID', 'Label']);
  assert.deepEqual(compound.rows, [[1, 'α🙂'], [2, 'β']]);
  assert.deepEqual(success(db.query(`SELECT 1 AS X UNION ALL SELECT 1 AS Y
    UNION ALL SELECT 2 AS Z INTERSECT SELECT 1.0 AS R ORDER BY R`)).rows, [[1]]);
  success(db.exec('CREATE TABLE conditional_values (v INT, fallback INT)'));
  success(db.exec('INSERT INTO conditional_values VALUES (NULL,7),(0,9),(2,NULL),(NULL,NULL)'));
  assert.deepEqual(success(db.query(`SELECT CASE WHEN v IS NULL THEN COALESCE(fallback,9)
    ELSE COALESCE(v,1/0) END AS value FROM conditional_values`)).rows, [[7], [0], [2], [9]]);
  assert.deepEqual(success(db.query(`SELECT SUM(COALESCE(v,fallback,0)) AS total,
    COUNT(COALESCE(v,fallback)) AS n,
    MIN(CASE v WHEN 0 THEN 1 ELSE COALESCE(v,fallback,9) END) AS smallest
    FROM conditional_values`)).rows, [[9, 3, 1]]);
  assert.deepEqual(success(db.query('SELECT IFNULL(v,fallback,9), NVL(v,fallback,9) FROM conditional_values')).rows,
    [[7, 7], [0, 0], [2, 2], [9, 9]]);
  assert.deepEqual(success(db.query(`SELECT ISNULL(v),NULLIF(v,0),
    COALESCE(v,IF(ISNULL(fallback),9,fallback)),COALESCE(v,0) BETWEEN 0 AND 1
    FROM conditional_values`)).rows,
    [[true, null, 7, true], [false, null, 0, true], [false, 2, 2, false], [true, null, 9, true]]);
  assert.deepEqual(success(db.query(`SELECT TRIM('x α🙂 x',' x'),LTRIM('xxα🙂xx','x'),
    RTRIM('xxα🙂xx','x'),LENGTH(TRIM('x α🙂 x',' x')),LENGTH(X'00FF'),
    COALESCE(NULL,LENGTH(LOWER('Ä🙂'))),TRIM(NULL,1/0)`)).rows,
    [['α🙂', 'α🙂xx', 'xxα🙂', 2, 2, 2, null]]);
  assert.ok(db.query('SELECT NULLIF(NULL,1/0)').error);
  assert.ok(db.query('SELECT COALESCE(NULL,1) BETWEEN NULL AND 1/0').error);
  // Cross multiple result-transfer blocks, including the small/large boundary.
  success(db.exec('CREATE TABLE bulk_transfer (id INT, label TEXT, active BOOL)'));
  const bulkExpected = Array.from({ length: 5003 }, (_, id) => [id, `é漢🙂<&_${id}`, id % 2 === 0]);
  for (let offset = 0; offset < bulkExpected.length; offset += 500) {
    const values = bulkExpected.slice(offset, offset + 500)
      .map(([id, label, active]) => `(${id}, '${label}', ${active})`).join(',');
    success(db.exec(`INSERT INTO bulk_transfer VALUES ${values}`));
  }
  for (const limit of [31, 32, 1023, 1024, 1025, bulkExpected.length]) {
    const bulk = success(db.query(`SELECT id, label, active FROM bulk_transfer LIMIT ${limit}`));
    assert.deepEqual(bulk.columns, ['id', 'label', 'active']);
    assert.deepEqual(bulk.rows, bulkExpected.slice(0, limit));
    assert.equal(bulk.count, limit);
    assert.equal(typeof bulk.elapsed_ms, 'number');
  }
  // Ranked text groups use the general aggregation path on TinyGo.
  assert.deepEqual(success(db.query(`SELECT label, SUM(id) AS total FROM bulk_transfer
    GROUP BY label ORDER BY total DESC LIMIT 3 OFFSET 2`)).rows,
    [5000, 4999, 4998].map(id => [bulkExpected[id][1], id]));
  // Large/deep pages exercise adaptive generic and unboxed float ordering.
  const byActivity = bulkExpected.slice().sort((a, b) => Number(b[2]) - Number(a[2]) || b[0] - a[0]);
  for (const [limit, offset] of [[4900, 0], [5, 4998]]) {
    assert.deepEqual(success(db.query(`SELECT id FROM bulk_transfer ORDER BY active DESC,id DESC LIMIT ${limit} OFFSET ${offset}`)).rows,
      byActivity.slice(offset, offset + limit).map(row => [row[0]]));
  }
  success(db.exec('CREATE TABLE ordered_floats (id INT, score FLOAT)'));
  const floatRows = Array.from({ length: 200 }, (_, id) => [id, ((id * 97) % 31) / 4]);
  success(db.exec(`INSERT INTO ordered_floats VALUES ${floatRows.map(([id, score]) => `(${id},${score})`).join(',')}`));
  const byScore = floatRows.slice().sort((a, b) => b[1] - a[1]);
  for (const [limit, offset] of [[190, 0], [3, 197]]) {
    assert.deepEqual(success(db.query(`SELECT id FROM ordered_floats ORDER BY score DESC LIMIT ${limit} OFFSET ${offset}`)).rows,
      byScore.slice(offset, offset + limit).map(row => [row[0]]));
  }
  success(db.exec('UPDATE ordered_floats SET score = COALESCE(score,1/0)'));
  success(db.exec('UPDATE ordered_floats SET score = CASE WHEN score IS NULL THEN 1/0 ELSE score END'));
  success(db.exec('UPDATE ordered_floats SET score = COALESCE(NULLIF(score,-1),LENGTH(TRIM(NULL)))'));
  assert.deepEqual(success(db.query('SELECT id,score FROM ordered_floats ORDER BY id')).rows, floatRows);
  const uniqueScores = [...new Set(floatRows.map(row => row[1]))];
  assert.deepEqual(success(db.query('SELECT DISTINCT score FROM ordered_floats')).rows,
    uniqueScores.map(score => [score]));
  assert.deepEqual(success(db.query('SELECT COUNT(DISTINCT score) FROM ordered_floats')).rows,
    [[uniqueScores.length]]);
  assert.deepEqual(success(db.query('SELECT id%2 AS parity,COUNT(DISTINCT score) AS n FROM ordered_floats GROUP BY id%2 ORDER BY parity')).rows,
    [0, 1].map(parity => [parity, new Set(floatRows.filter(row => row[0] % 2 === parity).map(row => row[1])).size]));
  success(db.exec('CREATE TABLE join_candidates (id INT, position INT)'));
  const joinRows = Array.from({ length: 145 }, (_, id) => [id, id]);
  joinRows.push([0, 145], [63, 146], [64, 147], [127, 148], [128, 149]);
  success(db.exec(`INSERT INTO join_candidates VALUES ${joinRows.map(([id, position]) => `(${id},${position})`).join(',')}`));
  const joined = floatRows.flatMap(([id]) => joinRows
    .filter(row => row[0] === id).map(row => [id, row[1]]));
  assert.deepEqual(success(db.query('SELECT l.id,r.position FROM ordered_floats l JOIN join_candidates r ON l.id=r.id ORDER BY l.id,r.position')).rows,
    joined);
  // CTE ordering binds source qualifiers and output aliases before pagination.
  const orderedCTE = success(db.query('WITH c AS (SELECT id,label,active FROM bulk_transfer) SELECT q.id AS id,q.label AS caption FROM c q WHERE q.id>=4900 ORDER BY q.active DESC,id DESC LIMIT 5 OFFSET 2'));
  assert.deepEqual(orderedCTE.columns, ['id', 'caption']);
  assert.deepEqual(orderedCTE.rows, [4998, 4996, 4994, 4992, 4990].map(id => bulkExpected[id].slice(0, 2)));
  assert.deepEqual(success(db.query('WITH c AS (SELECT id,label FROM bulk_transfer) SELECT q.id AS caption,q.label AS caption FROM c q ORDER BY caption DESC LIMIT 3')).rows,
    [999, 998, 997].map(id => [bulkExpected[id][1]]));
  success(db.exec('CREATE TABLE converted_values (id INT,input TEXT)'));
  success(db.exec("INSERT INTO converted_values VALUES (1,'12'),(2,'bad'),(3,NULL),(4,'7')"));
  for (const conversion of ['TRY_CONVERT(INT,input)', 'TRY_CAST(input AS INT)']) {
    assert.deepEqual(success(db.query(`SELECT id,${conversion} AS amount FROM converted_values`)).rows,
      [[1, 12], [2, null], [3, null], [4, 7]]);
    assert.deepEqual(success(db.query(`SELECT id FROM converted_values WHERE input IS NOT NULL AND ${conversion} IS NULL`)).rows,
      [[2]]);
  }
  assert.deepEqual(success(db.query('SELECT id FROM converted_values WHERE TRY_CONVERT(INT,input) BETWEEN 7 AND 12')).rows, [[1], [4]]);
  assert.deepEqual(success(db.query('SELECT id FROM converted_values WHERE CAST(input AS INT) NOT BETWEEN 8 AND 11 AND id=1')).rows, [[1]]);
  success(db.exec('CREATE TABLE ranked_vectors (id INT,embedding VECTOR)'));
  success(db.exec("INSERT INTO ranked_vectors VALUES (3,'[1,0]'),(1,'[1,0]'),(2,'[0,1]'),(4,NULL)"));
  assert.deepEqual(success(db.query("SELECT id,VEC_EUCLIDEAN_DISTANCE(embedding,'[1,0]') AS distance FROM ranked_vectors WHERE id BETWEEN 1 AND 3 ORDER BY distance LIMIT 2")).rows, [[3, 0], [1, 0]]);
  assert.ok(db.query("SELECT VEC_L2_DISTANCE(embedding,'[1,0]',99) AS distance FROM ranked_vectors WHERE id=1 ORDER BY distance LIMIT 1").error);
  assert.deepEqual(success(db.query("SELECT id FROM VEC_SEARCH('ranked_vectors','embedding','[1,0]',100000,'l2','ivf')")).rows,
    [[3], [1], [2]]);
  for (const index of ['flat', 'hnsw']) {
    assert.deepEqual(success(db.query(`SELECT id,_vec_distance,_vec_rank FROM VEC_SEARCH_FILTERED(
      'ranked_vectors','embedding','[1,0]',100000,
      '{"metric":"l2","index":"${index}","pre_filter":{"id_column":"id","allowed_row_ids":[1,3]}}')`)).rows,
      [[3, 0, 1], [1, 0, 2]]);
  }
  // Mutating an index run must visit every original candidate exactly once.
  success(db.exec('CREATE TABLE indexed_edits (id INT PRIMARY KEY, category TEXT, code INT, amount INT)'));
  success(db.exec("INSERT INTO indexed_edits VALUES (3,'a',10,7),(1,'b',10,8),(2,'a',10,9)"));
  success(db.exec('CREATE INDEX indexed_edits_key ON indexed_edits(category,code)'));
  assert.deepEqual(success(db.query("UPDATE indexed_edits SET category='moved' WHERE category='a' AND code=10 RETURNING id")).rows, [[3], [2]]);
  assert.deepEqual(success(db.query("UPDATE indexed_edits SET amount=amount WHERE category='moved' RETURNING id,amount")).rows, [[3, 7], [2, 9]]);
  assert.ok(db.exec("UPDATE indexed_edits SET id=999 WHERE category='moved'").error);
  assert.deepEqual(success(db.query("SELECT id,amount FROM indexed_edits WHERE category='moved'")).rows, [[3, 7], [2, 9]]);
  success(db.exec("CREATE TABLE batch_defaults (id INT, amount INT DEFAULT 7, label TEXT DEFAULT 'base')"));
  success(db.exec('INSERT INTO batch_defaults (id) VALUES '
    + Array.from({ length: 131 }, (_, id) => `(${id})`).join(',')));
  assert.deepEqual(success(db.query('SELECT COUNT(*),SUM(amount) FROM batch_defaults')).rows, [[131, 917]]);
  success(db.exec('CREATE TEMP TABLE selected_stage AS WITH c AS (SELECT id,label FROM bulk_transfer) SELECT q.id AS id,q.label AS label FROM c q WHERE q.id>=4999'));
  assert.deepEqual(success(db.query('SELECT id,label FROM selected_stage')).rows, bulkExpected.slice(4999).map(row => row.slice(0, 2)));
  assert.deepEqual(success(db.query('DELETE FROM selected_stage WHERE id=5001 RETURNING id,label')).rows, [bulkExpected[5001].slice(0, 2)]);
  assert.ok(db.query('DELETE FROM selected_stage WHERE id>=0 RETURNING missing').error);
  assert.deepEqual(success(db.query('SELECT id FROM selected_stage ORDER BY id')).rows, [[4999], [5000], [5002]]);
  success(db.exec('INSERT INTO selected_stage WITH c AS (SELECT id,label FROM bulk_transfer) SELECT q.id,q.label FROM c q WHERE q.id>=1 AND q.id<3'));
  assert.deepEqual(success(db.query('SELECT id FROM selected_stage ORDER BY id')).rows, [[1], [2], [4999], [5000], [5002]]);
  const contracts = JSON.parse(fs.readFileSync(path.join(__dirname,
    '../internal/engine/testdata/sql_semantics.json'), 'utf8'));
  for (const sql of contracts.setup) success(db.exec(sql));
  for (const contract of contracts.cases) {
    const actual = db.query(contract.sql);
    if (contract.error) {
      assert.ok(actual.error?.includes(contract.error),
        `${contract.name}: expected ${contract.error}, got ${JSON.stringify(actual)}`);
    } else {
      success(actual);
      assert.deepEqual(actual.columns, contract.columns, `${contract.name}: columns`);
      assert.deepEqual(actual.rows, contract.rows, `${contract.name}: rows`);
    }
  }
  // Revisit a warmed neighbor index across ingestion and structural edits.
  success(db.exec('CREATE TABLE context_edits (id INT PRIMARY KEY, doc TEXT, chunk INT)'));
  success(db.exec("INSERT INTO context_edits VALUES (1,'a',2),(2,'a',0),(3,'b',1)"));
  success(db.exec('CREATE TABLE context_edit_hits (doc TEXT, chunk INT)'));
  success(db.exec("INSERT INTO context_edit_hits VALUES ('a',0)"));
  const contextRows = () => success(db.query(`SELECT id FROM RAG_CONTEXT_FROM(
    'context_edits','doc','chunk','context_edit_hits','doc','chunk',0,1) ORDER BY id`)).rows;
  assert.deepEqual(contextRows(), [[2]]);
  success(db.exec("INSERT INTO context_edits VALUES (4,'a',1),(5,'a',1)"));
  assert.deepEqual(contextRows(), [[2],[4]]); // Duplicate positions keep the first source row.
  success(db.exec('UPDATE context_edits SET chunk=9 WHERE id=4'));
  assert.deepEqual(contextRows(), [[2],[5]]);
  success(db.exec('DELETE FROM context_edits WHERE id=2'));
  assert.deepEqual(contextRows(), [[5]]);
  const escaped = db.query("SELECT HTML_ESCAPE('<b>&</b>') AS escaped");
  if (process.argv[4] === 'tinygo') {
    assert.ok(escaped.error, 'TinyGo HTML escaping must report an error');
  } else {
    assert.deepEqual(success(escaped).rows, [['&lt;b&gt;&amp;&lt;/b&gt;']]);
  }
  const template = db.query(`SELECT HTML_TEMPLATE('<b>{{.name}}</b>', '{"name":"x"}') AS rendered`);
  if (process.argv[4] === 'minimal' || process.argv[4] === 'tinygo') {
    assert.ok(template.error, 'minimal templates must report an error');
    assert.ok(db.query("SELECT HTTP('https://example.com')").error, 'minimal HTTP must report an error');
  } else {
    assert.deepEqual(success(template).rows, [['<b>x</b>']]);
  }
  success(db.begin());
  success(db.exec("UPDATE items SET label = 'rolled back' WHERE id = 0"));
  success(db.rollback());
  assert.deepEqual(success(db.query('SELECT label FROM items WHERE id = 0')).rows, [['item_0']]);
  success(db.begin());
  success(db.exec("UPDATE items SET label = 'committed' WHERE id = 0"));
  success(db.commit());
  assert.deepEqual(success(db.query('SELECT label FROM items WHERE id = 0')).rows, [['committed']]);
  success(db.exec('CREATE TABLE mutable (id INT PRIMARY KEY, meta JSON)'));
  success(db.exec(`INSERT INTO mutable VALUES (1, '{"nested":{"value":"original"}}')`));
  success(db.begin());
  success(db.exec(`UPDATE mutable SET meta = JSON_SET(meta, 'nested.value', 'changed') WHERE id = 1`));
  assert.deepEqual(success(db.query("SELECT JSON_GET(meta, 'nested.value') FROM mutable")).rows, [['changed']]);
  success(db.exec('ALTER TABLE items ADD COLUMN extra INT'));
  success(db.exec("INSERT INTO items (id, label, active) VALUES (200, 'temporary', true)"));
  success(db.exec('DELETE FROM items WHERE id = 1'));
  success(db.rollback());
  assert.deepEqual(success(db.query("SELECT JSON_GET(meta, 'nested.value') FROM mutable")).rows, [['original']]);
  const rolledBack = success(db.query('SELECT * FROM items ORDER BY id'));
  assert.deepEqual(rolledBack.columns, ['id', 'label', 'active']);
  expected[0][1] = 'committed';
  assert.deepEqual(rolledBack.rows, expected);
  // Exercise the optimized numeric geometry decode and its escaped-key fallback.
  assert.deepEqual(success(db.query(`SELECT GEO_LON('{"type":"Point","coordinates":[13.405,52.52]}')`)).rows, [[13.405]]);
  assert.deepEqual(success(db.query(`SELECT GEO_LAT('{"ty\\u0070e":"Point","coordinates":[13.405,52.52]}')`)).rows, [[52.52]]);
  const track = "ST_GeomFromText('LINESTRING Z(0 0 10,2 0 20,2 2 30)')";
  assert.deepEqual(success(db.query(`SELECT ST_NPoints(ST_LineSubstring(${track},0.25,0.75)),
    ST_Z(ST_PointN(${track},-1)), GEO_LINE_LOCATE_POINT(${track},GEO_POINT(1,1)),
    ST_Z(ST_ClosestPoint(${track},GEO_POINT(4,1)))`)).rows, [[3, 30, 0.25, 25]]);
  if (db.exportDB) {
    const snapshot = success(db.exportDB());
    success(db.close());
    assert.equal(db.importDB(snapshot.data, 'file://unsupported').success, false);
    assert.equal(db.status().connected, false, 'invalid import must leave the connection untouched');
    success(db.importDB(snapshot.data, 'mem://?tenant=integration'));
    assert.deepEqual(success(db.query('SELECT label FROM items WHERE id = 0')).rows, [['committed']]);
  }
  success(db.close());
  assert.ok(db.query('SELECT 1').error, 'closed database must reject queries');
  success(db.open());
  assert.ok(db.query('SELECT * FROM items').error, 'reopening must reset database and query cache');
  const generated = success(db.query('SELECT UUID() AS id')).rows[0][0];
  assert.match(generated, /^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/);
  const created = db.exec("CREATE USER reader WITH PASSWORD 'test-only'");
  if (process.argv[4] === 'full') {
    success(created);
  } else {
    assert.match(created.error, /WASM_PROFILE=full/);
    assert.match(db.exec("ALTER USER reader WITH PASSWORD 'changed'").error, /WASM_PROFILE=full/);
    assert.deepEqual(success(db.query('SELECT 1')).rows, [[1]]);
  }
  success(db.close());
  console.log(`WASM integration passed: ${path.basename(process.argv[2])}`);
  process.exit(0);
}
main().catch(error => { console.error(error); process.exit(1); });
