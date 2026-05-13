
'use strict';

/**
 * FluxCSV — Examples
 *
 * Run any example:
 *   node examples.js basic
 *   node examples.js headers
 *   node examples.js stream
 *   node examples.js cast
 *   node examples.js errors
 *   node examples.js all        (runs all)
 */

const { parse, parseSync, PureDFAParser, CSVReader } = require('./index.js');

const EXAMPLES = {};

// ============================================================================
// 1. Basic — parseSync, simplest possible usage
// ============================================================================

EXAMPLES.basic = function basicExamples() {
  console.log('── 1. Basic usage (parseSync) ──────────────────────────');

  // Single row
  let result = parseSync('Alice,30,engineer');
  console.log('Single row:');
  console.log(result);
  // → [['Alice', '30', 'engineer']]

  // Multiple rows
  result = parseSync('Alice,30\nBob,25\nCarol,35');
  console.log('\nMultiple rows:');
  console.log(result);
  // → [['Alice','30'], ['Bob','25'], ['Carol','35']]

  // Trailing newline is fine
  result = parseSync('a,b,c\n');
  console.log('\nTrailing newline (ignored):');
  console.log(result);
  // → [['a', 'b', 'c']]

  // Empty fields
  result = parseSync('Alice,,engineer');
  console.log('\nEmpty middle field:');
  console.log(result);
  // → [['Alice', '', 'engineer']]

  result = parseSync('Alice,30,');
  console.log('\nTrailing comma (final empty field):');
  console.log(result);
  // → [['Alice', '30', '']]
};

// ============================================================================
// 2. Headers — first row becomes object keys
// ============================================================================

EXAMPLES.headers = function headersExamples() {
  console.log('\n── 2. Headers ──────────────────────────────────────────');

  const csv = `name,age,role
Alice,30,engineer
Bob,25,designer
Carol,35,manager`;

  const result = parseSync(csv, { headers: true });
  console.log('rows with headers:');
  result.forEach(row => console.log(row));
  // → { name: 'Alice', age: '30', role: 'engineer' }
  // → { name: 'Bob',   age: '25', role: 'designer' }
  // → { name: 'Carol', age: '35', role: 'manager'  }

  // Access individual fields
  console.log('\nFirst row name:', result[0].name);
  console.log('All ages:', result.map(r => r.age));
};

// ============================================================================
// 3. Quoted fields — commas and newlines inside values
// ============================================================================

EXAMPLES.quoted = function quotedExamples() {
  console.log('\n── 3. Quoted fields ────────────────────────────────────');

  // Comma inside a field
  let result = parseSync('"Smith, John",30,engineer');
  console.log('Comma inside quoted field:');
  console.log(result);
  // → [['Smith, John', '30', 'engineer']]

  // Newline inside a field
  result = parseSync('"line one\nline two",b');
  console.log('\nNewline inside quoted field:');
  console.log(result[0][0]);
  // → 'line one\nline two'

  // Double-quote escape: "" → "
  result = parseSync('"He said ""hello""",done');
  console.log('\nDouble-quote escape:');
  console.log(result);
  // → [['He said "hello"', 'done']]

  // Mix of quoted and unquoted fields
  result = parseSync('plain,"quoted, field",plain');
  console.log('\nMixed quoted/unquoted:');
  console.log(result);
  // → [['plain', 'quoted, field', 'plain']]
};

// ============================================================================
// 4. Async parse() — Promise-based
// ============================================================================

EXAMPLES.async = async function asyncExamples() {
  console.log('\n── 4. Async parse() ────────────────────────────────────');

  const csv = 'name,score\nAlice,95\nBob,87\nCarol,92';

  const rows = await parse(csv, { headers: true });
  console.log('Parsed with await:');
  rows.forEach(r => console.log(`  ${r.name}: ${r.score}`));

  // Top scorer
  const top = rows.reduce((best, r) =>
    Number(r.score) > Number(best.score) ? r : best
  );
  console.log('\nTop scorer:', top.name, '(' + top.score + ')');
};

// ============================================================================
// 5. Streaming Transform — for large files
// ============================================================================

EXAMPLES.stream = async function streamExamples() {
  console.log('\n── 5. Streaming Transform ──────────────────────────────');

  // Process rows one at a time as they arrive — good for huge files
  const result = await new Promise((resolve, reject) => {
    const parser = new PureDFAParser({ headers: true });
    const rows = [];

    parser.on('data', row => {
      // Process each row as it arrives — no need to hold the whole file in memory
      rows.push(row);
    });
    parser.on('end',   () => resolve(rows));
    parser.on('error', reject);
    parser.on('metrics', m => {
      console.log(`Parsed ${m.rowsProcessed} rows in ${m.duration}ms`);
    });

    // Simulate chunks arriving (like reading a file in pieces)
    parser.write('id,product,price\n');
    parser.write('1,Widget A,9.99\n');
    parser.write('2,Widget B,');  // value split across chunks!
    parser.write('14.99\n');
    parser.write('3,Widget C,4.49\n');
    parser.end();
  });

  console.log('Rows (streamed, value split across chunks):');
  result.forEach(r => console.log(`  [${r.id}] ${r.product} — $${r.price}`));

  // Pipe from a Node.js Readable
  const { Readable } = require('stream');
  const csvData = 'x,y\n1,2\n3,4\n5,6';
  const readable = Readable.from([csvData]);
  const parser2  = new PureDFAParser({ headers: true });
  readable.pipe(parser2);

  const piped = [];
  for await (const row of parser2) piped.push(row);
  console.log('\nFrom piped readable:', piped);
};

// ============================================================================
// 6. CSVReader — async iterator, ideal for files
// ============================================================================

EXAMPLES.reader = async function readerExamples() {
  console.log('\n── 6. CSVReader (async iterator) ───────────────────────');

  const { Readable } = require('stream');
  const src = Readable.from(['name,city\n', 'Alice,NYC\n', 'Bob,LA\n', 'Carol,Chicago']);

  // Register event handlers BEFORE iteration — they're queued and attached automatically
  const reader = new CSVReader(src, { headers: true });
  reader.on('metrics', m => console.log(`  metrics: ${m.rowsProcessed} rows, ${m.duration}ms`));

  console.log('Iterating rows:');
  for await (const row of reader) {
    console.log(`  ${row.name} lives in ${row.city}`);
  }

  // .toArray() convenience method
  const src2 = Readable.from(['a,b\n1,2\n3,4']);
  const rows = await new CSVReader(src2).toArray();
  console.log('\n.toArray():', rows);
};

// ============================================================================
// 7. cast — transform field values on the fly
// ============================================================================

EXAMPLES.cast = function castExamples() {
  console.log('\n── 7. cast — transforming field values ─────────────────');

  // Auto-cast numbers
  const autoNumber = (value) => {
    const n = Number(value);
    return isNaN(n) ? value : n;
  };

  let result = parseSync('name,age,score\nAlice,30,9.5\nBob,25,8.0', {
    headers: true,
    cast: autoNumber,
  });
  console.log('Auto-cast numbers:');
  result.forEach(r => console.log(`  ${r.name}: age=${r.age} (${typeof r.age}), score=${r.score} (${typeof r.score})`));

  // Cast specific columns using context.column
  result = parseSync('date,amount,note\n2024-01-15,99.99,Coffee\n2024-02-01,250.00,Rent', {
    headers: true,
    cast: (value, ctx) => {
      if (ctx.column === 'amount') return parseFloat(value);
      if (ctx.column === 'date')   return new Date(value);
      return value;
    },
  });
  console.log('\nCast specific columns:');
  result.forEach(r => console.log(`  ${r.date.toISOString().slice(0,10)} — $${r.amount.toFixed(2)} (${r.note})`));

  // Cast booleans
  result = parseSync('enabled,name\ntrue,Alice\nfalse,Bob\ntrue,Carol', {
    headers: true,
    cast: (v, ctx) => ctx.column === 'enabled' ? v === 'true' : v,
  });
  console.log('\nCast booleans:');
  result.forEach(r => console.log(`  ${r.name}: enabled=${r.enabled} (${typeof r.enabled})`));
};

// ============================================================================
// 8. Options — delimiter, trim, skipEmptyLines
// ============================================================================

EXAMPLES.options = function optionsExamples() {
  console.log('\n── 8. Options ──────────────────────────────────────────');

  // Custom delimiter — TSV
  let result = parseSync('name\tage\trole\nAlice\t30\tengineer', {
    delimiter: '\t',
    headers: true,
  });
  console.log('TSV (tab-delimited):');
  console.log(result);

  // Semicolon-delimited (common in European locales)
  result = parseSync('name;age\nAlice;30\nBob;25', {
    delimiter: ';',
    headers: true,
  });
  console.log('\nSemicolon-delimited:');
  console.log(result);

  // trim: true — strips whitespace from unquoted fields only
  result = parseSync('  Alice  ,  30  ,  engineer  ', { trim: true });
  console.log('\ntrim: unquoted fields stripped:');
  console.log(result);

  result = parseSync('" keep spaces ",trimmed ', { trim: true });
  console.log('\ntrim: quoted fields are NOT trimmed:');
  console.log(result);
  // → [[' keep spaces ', 'trimmed']]

  // skipEmptyLines
  result = parseSync('a,b\n\n\nc,d\n\ne,f', { skipEmptyLines: true });
  console.log('\nskipEmptyLines:');
  console.log(result);
  // → [['a','b'], ['c','d'], ['e','f']]
};

// ============================================================================
// 9. Error handling
// ============================================================================

EXAMPLES.errors = function errorExamples() {
  console.log('\n── 9. Error handling ───────────────────────────────────');

  // Column count mismatch — throws by default
  console.log('Column count mismatch (no headers):');
  try {
    parseSync('a,b\nc,d,e');
  } catch (e) {
    console.log('  Error caught:', e.message);
  }

  // With headers
  console.log('\nColumn count mismatch (with headers):');
  try {
    parseSync('name,age\nAlice\nBob,25', { headers: true });
  } catch (e) {
    console.log('  Error caught:', e.message);
  }

  // skipLinesWithError: skip bad rows, keep good ones
  const warnings = [];
  const result = parseSync('name,age\nAlice,30\nBob\nCarol,35', {
    headers: true,
    skipLinesWithError: true,
  });
  console.log('\nskipLinesWithError — bad rows skipped, good rows kept:');
  console.log(result);

  // Unclosed quote
  console.log('\nUnclosed quote:');
  try {
    parseSync('"unclosed');
  } catch (e) {
    console.log('  Error caught:', e.message);
  }

  // relaxQuotes — tolerate malformed quoting
  const result2 = parseSync('"bad"extra,ok', { relaxQuotes: true });
  console.log('\nrelaxQuotes — malformed quoting tolerated:');
  console.log(result2);
};

// ============================================================================
// 10. Real-world — CSV with BOM, mixed line endings, special chars
// ============================================================================

EXAMPLES.realworld = function realWorldExamples() {
  console.log('\n── 10. Real-world CSV ──────────────────────────────────');

  // BOM (byte order mark) — common from Excel/Windows exports
  const withBOM = '\uFEFFname,city\nAlice,New York\nBob,Los Angeles';
  const result = parseSync(withBOM, { headers: true });
  console.log('BOM-prefixed CSV (BOM stripped automatically):');
  console.log(result);
  // Note: 'name' key is correct, not '\uFEFFname'

  // CRLF line endings (Windows)
  const crlf = 'name,age\r\nAlice,30\r\nBob,25\r\n';
  const result2 = parseSync(crlf, { headers: true });
  console.log('\nCRLF line endings:');
  console.log(result2);

  // Addresses with commas — must be quoted
  const addresses = `name,address,city
Alice,"123 Main St, Apt 4",Springfield
Bob,"456 Oak Ave",Shelbyville`;
  const result3 = parseSync(addresses, { headers: true });
  console.log('\nAddresses with commas:');
  result3.forEach(r => console.log(`  ${r.name}: ${r.address}, ${r.city}`));

  // Multi-line notes
  const notes = `id,note
1,"First line
Second line
Third line"
2,"Single line"`;
  const result4 = parseSync(notes, { headers: true });
  console.log('\nMulti-line fields:');
  result4.forEach(r => {
    const lines = r.note.split('\n').length;
    console.log(`  Row ${r.id}: ${lines} line(s)`);
  });
};

// ============================================================================
// Runner
// ============================================================================

async function runAll() {
  await EXAMPLES.basic();
  await EXAMPLES.headers();
  await EXAMPLES.quoted();
  await EXAMPLES.async();
  await EXAMPLES.stream();
  await EXAMPLES.reader();
  await EXAMPLES.cast();
  await EXAMPLES.options();
  await EXAMPLES.errors();
  await EXAMPLES.realworld();
  console.log('\n✓ All examples complete');
}

const target = process.argv[2] || 'all';

if (target === 'all') {
  runAll().catch(console.error);
} else if (EXAMPLES[target]) {
  Promise.resolve(EXAMPLES[target]()).catch(console.error);
} else {
  console.error(`Unknown example: ${target}`);
  console.error('Available:', Object.keys(EXAMPLES).join(', '), 'all');
  process.exit(1);
}

