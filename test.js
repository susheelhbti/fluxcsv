
'use strict';

const { parse, parseSync, PureDFAParser, CSVReader } = require('./index.js');

let passed = 0;
let failed = 0;

async function test(name, fn) {
  try {
    await fn();
    console.log(`  ✓  ${name}`);
    passed++;
  } catch (e) {
    console.log(`  ✗  ${name}`);
    console.log(`     ${e.message}`);
    failed++;
  }
}

function eq(a, b) {
  const as = JSON.stringify(a), bs = JSON.stringify(b);
  if (as !== bs) throw new Error(`\n       got: ${as}\n  expected: ${bs}`);
}

function throws(fn, msgFragment) {
  try { fn(); }
  catch (e) {
    if (msgFragment && !e.message.includes(msgFragment))
      throw new Error(`Expected error containing "${msgFragment}", got: ${e.message}`);
    return;
  }
  throw new Error('Expected an error but none was thrown');
}

// Helper: collect records from a streaming parser
function stream(input, options = {}) {
  return new Promise((resolve, reject) => {
    const parser = new PureDFAParser(options);
    const rows = [];
    parser.on('data', r => rows.push(r));
    parser.on('end', () => resolve(rows));
    parser.on('error', reject);
    parser.write(input);
    parser.end();
  });
}

async function run() {

  // ============================================================
  console.log('\nBasic parsing');
  // ============================================================

  await test('single row', () => {
    eq(parseSync('a,b,c'), [['a','b','c']]);
  });

  await test('multiple rows', () => {
    eq(parseSync('a,b\nc,d'), [['a','b'],['c','d']]);
  });

  await test('trailing newline is ignored', () => {
    eq(parseSync('a,b\n'), [['a','b']]);
  });

  await test('empty input returns []', () => {
    eq(parseSync(''), []);
  });

  await test('newline-only input returns []', () => {
    eq(parseSync('\n'), []);
  });

  await test('only whitespace (no trim)', () => {
    eq(parseSync('  ,  '), [['  ','  ']]);
  });

  // ============================================================
  console.log('\nEmpty fields');
  // ============================================================

  await test('empty middle field: a,,c', () => {
    eq(parseSync('a,,c'), [['a','','c']]);
  });

  await test('empty first field: ,b,c', () => {
    eq(parseSync(',b,c'), [['','b','c']]);
  });

  await test('trailing comma: a,b,', () => {
    eq(parseSync('a,b,'), [['a','b','']]);
  });

  await test('only commas: ,,', () => {
    eq(parseSync(',,'), [['','','']]);
  });

  await test('single comma: ,', () => {
    eq(parseSync(','), [['','']]);
  });

  await test('trailing comma across two rows', () => {
    eq(parseSync('a,\nb,'), [['a',''],['b','']]);
  });

  // ============================================================
  console.log('\nQuoted fields');
  // ============================================================

  await test('quoted field followed by unquoted: "hello",world', () => {
    eq(parseSync('"hello",world'), [['hello','world']]);
  });

  await test('quoted field in middle: a,"b,c",d', () => {
    eq(parseSync('a,"b,c",d'), [['a','b,c','d']]);
  });

  await test('double-quote escape: "say ""hi"""', () => {
    eq(parseSync('"say ""hi"""'), [['say "hi"']]);
  });

  await test('double-quote only: """"', () => {
    eq(parseSync('""""'), [['"']]);
  });

  await test('quoted field with embedded newline', () => {
    eq(parseSync('"line1\nline2",b'), [['line1\nline2','b']]);
  });

  await test('quoted field at end of row then second row', () => {
    eq(parseSync('a,"b"\nc,d'), [['a','b'],['c','d']]);
  });

  await test('all quoted fields on two rows', () => {
    eq(parseSync('"a","b"\n"c","d"'), [['a','b'],['c','d']]);
  });

  await test('empty quoted field: ""', () => {
    eq(parseSync('""'), [['']]);
  });

  await test('empty quoted field between others: a,"",c', () => {
    eq(parseSync('a,"",c'), [['a','','c']]);
  });

  await test('quoted field with embedded delimiter and newline', () => {
    eq(parseSync('"a,\nb"'), [['a,\nb']]);
  });

  await test('"a"\n — quoted field ending row, then no more rows', () => {
    eq(parseSync('"a"\n'), [['a']]);
  });

  // ============================================================
  console.log('\nHeaders');
  // ============================================================

  await test('headers: true produces objects', () => {
    eq(parseSync('name,age\nAlice,30', { headers: true }), [{ name: 'Alice', age: '30' }]);
  });

  await test('headers with quoted values', () => {
    eq(parseSync('name\n"Alice, Jr."', { headers: true }), [{ name: 'Alice, Jr.' }]);
  });

  await test('headers with multiple data rows', () => {
    eq(parseSync('a,b\n1,2\n3,4', { headers: true }), [{ a:'1', b:'2' }, { a:'3', b:'4' }]);
  });

  await test('headers — column mismatch throws by default', () => {
    throws(() => parseSync('a,b\nc', { headers: true }), 'mismatch');
  });

  await test('headers — mismatch skipped with skipLinesWithError', async () => {
    const warnings = [];
    const rows = await new Promise((resolve, reject) => {
      const parser = new PureDFAParser({ headers: true, skipLinesWithError: true });
      const res = [];
      parser.on('data', r => res.push(r));
      parser.on('warning', w => warnings.push(w));
      parser.on('end', () => resolve(res));
      parser.on('error', reject);
      parser.write('a,b\nc\n1,2');
      parser.end();
    });
    eq(rows, [{ a:'1', b:'2' }]);
    if (warnings.length === 0) throw new Error('Expected a warning for bad row');
  });

  // ============================================================
  console.log('\nColumn count (array mode, no headers)');
  // ============================================================

  await test('consistent columns — no error', () => {
    eq(parseSync('a,b\nc,d'), [['a','b'],['c','d']]);
  });

  await test('column mismatch throws by default (no headers)', () => {
    throws(() => parseSync('a,b\nc'), 'mismatch');
  });

  await test('relaxColumnCount: true allows ragged rows', () => {
    eq(parseSync('a,b\nc', { relaxColumnCount: true }), [['a','b'],['c']]);
  });

  // ============================================================
  console.log('\nOptions');
  // ============================================================

  await test('trim: true strips whitespace', () => {
    eq(parseSync(' a , b ', { trim: true }), [['a','b']]);
  });

  await test('trim does not affect quoted whitespace', () => {
    eq(parseSync('" a "," b "', { trim: true }), [[' a ',' b ']]);
  });

  await test('skipEmptyLines: true drops blank rows', () => {
    eq(parseSync('a\n\nb', { skipEmptyLines: true }), [['a'],['b']]);
  });

  await test('custom delimiter: semicolon', () => {
    eq(parseSync('a;b;c', { delimiter: ';' }), [['a','b','c']]);
  });

  await test('cast to number', () => {
    eq(parseSync('1,2,3', { cast: v => isNaN(v) ? v : Number(v) }), [[1,2,3]]);
  });

  await test('cast receives column name with headers', () => {
    const cols = [];
    parseSync('x,y\n1,2', {
      headers: true,
      cast: (v, ctx) => { cols.push(ctx.column); return v; }
    });
    eq(cols, ['x', 'y']);
  });

  // ============================================================
  console.log('\nLine endings');
  // ============================================================

  await test('CRLF', () => {
    eq(parseSync('a,b\r\nc,d'), [['a','b'],['c','d']]);
  });

  await test('CR only', () => {
    eq(parseSync('a,b\rc,d'), [['a','b'],['c','d']]);
  });

  await test('mixed LF and CRLF', () => {
    eq(parseSync('a\nb\r\nc'), [['a'],['b'],['c']]);
  });

  // ============================================================
  console.log('\nEdge cases');
  // ============================================================

  await test('single field no newline', () => {
    eq(parseSync('hello'), [['hello']]);
  });

  await test('BOM stripped from first field', () => {
    eq(parseSync('\uFEFFa,b'), [['a','b']]);
  });

  await test('BOM with headers', () => {
    eq(parseSync('\uFEFFname\nAlice', { headers: true }), [{ name: 'Alice' }]);
  });

  await test('relaxColumnCount: true — mixed lengths', () => {
    eq(parseSync('a,b\nc', { relaxColumnCount: true }), [['a','b'],['c']]);
  });

  // ============================================================
  console.log('\nAsync parse()');
  // ============================================================

  await test('basic async parse', async () => {
    eq(await parse('a,b\nc,d'), [['a','b'],['c','d']]);
  });

  await test('async parse with quoted fields', async () => {
    eq(await parse('"hello",world\n"foo","bar"'), [['hello','world'],['foo','bar']]);
  });

  await test('async parse with headers', async () => {
    eq(await parse('id,val\n1,x', { headers: true }), [{ id:'1', val:'x' }]);
  });

  // ============================================================
  console.log('\nStreaming (multi-chunk)');
  // ============================================================

  await test('field split across two chunks', async () => {
    const rows = await new Promise((resolve, reject) => {
      const parser = new PureDFAParser();
      const res = [];
      parser.on('data', r => res.push(r));
      parser.on('end', () => resolve(res));
      parser.on('error', reject);
      parser.write('"hel');
      parser.write('lo",');
      parser.write('world');
      parser.end();
    });
    eq(rows, [['hello','world']]);
  });

  await test('row split across two chunks', async () => {
    const rows = await new Promise((resolve, reject) => {
      const parser = new PureDFAParser();
      const res = [];
      parser.on('data', r => res.push(r));
      parser.on('end', () => resolve(res));
      parser.on('error', reject);
      parser.write('a,b\n');
      parser.write('c,d');
      parser.end();
    });
    eq(rows, [['a','b'],['c','d']]);
  });

  await test('single-byte chunks', async () => {
    const input = 'a,"b,c"\n1,2';
    const rows = await new Promise((resolve, reject) => {
      const parser = new PureDFAParser();
      const res = [];
      parser.on('data', r => res.push(r));
      parser.on('end', () => resolve(res));
      parser.on('error', reject);
      for (const ch of input) parser.write(ch);
      parser.end();
    });
    eq(rows, [['a','b,c'],['1','2']]);
  });

  await test('trailing comma in last chunk', async () => {
    const rows = await stream('a,b,');
    eq(rows, [['a','b','']]);
  });

  // ============================================================
  console.log('\nCSVReader event queuing');
  // ============================================================

  await test('CSVReader.on() before iteration attaches handler', async () => {
    const { Readable } = require('stream');
    const src = Readable.from(['a,b\n', 'c,d']);
    const reader = new CSVReader(src);
    const warnings = [];
    reader.on('metrics', m => {}); // should not throw even before iteration
    const rows = await reader.toArray();
    eq(rows, [['a','b'],['c','d']]);
  });

  // ============================================================
  console.log('\nError handling');
  // ============================================================

  await test('unclosed quote throws', async () => {
    let threw = false;
    try { await parse('"unclosed'); } catch { threw = true; }
    if (!threw) throw new Error('Expected error');
  });

  await test('skipLinesWithError: best-effort recovery', async () => {
    const recovered = [];
    const rows = await new Promise((resolve, reject) => {
      const parser = new PureDFAParser({ skipLinesWithError: true, relaxColumnCount: true });
      const res = [];
      parser.on('data', r => res.push(r));
      parser.on('recovered', e => recovered.push(e));
      parser.on('end', () => resolve(res));
      parser.on('error', reject);
      parser.write('a,b\n"bad"EXTRA,x\nc,d');
      parser.end();
    });
    // c,d should still be parsed after recovery
    if (!rows.some(r => r[0] === 'c')) throw new Error('Expected c,d row after recovery');
  });

  // ============================================================

  const total = passed + failed;
  console.log(`\n${'─'.repeat(42)}`);
  console.log(`  ${passed}/${total} passed${failed > 0 ? `, ${failed} FAILED` : ''}`);
  if (failed > 0) process.exit(1);
}

run().catch(err => { console.error(err); process.exit(1); });

