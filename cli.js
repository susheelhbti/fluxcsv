#!/usr/bin/env node
'use strict';

// fluxcsv — CLI tool
// Usage:
//   fluxcsv input.csv                  → JSON array of arrays to stdout
//   fluxcsv input.csv --headers        → JSON array of objects
//   fluxcsv input.csv --delimiter=;    → semicolon-delimited
//   cat data.csv | fluxcsv --headers   → pipe from stdin
//   fluxcsv --help

const { CSVReader } = require('./index.js');

const args = process.argv.slice(2);

if (args.includes('--help') || args.includes('-h')) {
  console.log(`
Usage: fluxcsv [file] [options]

  If no file is given, reads from stdin.

Options:
  --headers          First row as keys; output objects instead of arrays
  --delimiter=CHAR   Field separator (default: ,)
  --quote=CHAR       Quote character (default: ")
  --trim             Trim whitespace from unquoted fields
  --skip-empty       Skip blank rows
  --relax            Allow ragged rows and malformed quotes
  --pretty           Pretty-print JSON output
  --help, -h         Show this help

Examples:
  fluxcsv data.csv --headers
  fluxcsv data.csv --delimiter=\\; --headers
  cat data.csv | fluxcsv --headers --pretty
  fluxcsv data.csv --trim --skip-empty > output.json
`);
  process.exit(0);
}

const flags = {};
const positional = [];

for (const arg of args) {
  if (arg.startsWith('--')) {
    const [key, val] = arg.slice(2).split('=');
    flags[key] = val ?? true;
  } else {
    positional.push(arg);
  }
}

const source   = positional[0] || process.stdin;
const pretty   = flags.pretty  ? 2 : 0;
const options  = {
  headers:          !!flags.headers,
  delimiter:        flags.delimiter || ',',
  quote:            flags.quote     || '"',
  trim:             !!flags.trim,
  skipEmptyLines:   !!flags['skip-empty'],
  relaxQuotes:      !!flags.relax,
  relaxColumnCount: !!flags.relax,
};

(async () => {
  const reader  = new CSVReader(source, options);
  const results = [];

  reader.on('warning', w => {
    process.stderr.write(`Warning: ${w?.error?.message || JSON.stringify(w)}\n`);
  });

  for await (const row of reader) {
    results.push(row);
  }

  process.stdout.write(JSON.stringify(results, null, pretty) + '\n');
})().catch(err => {
  process.stderr.write(`Error: ${err.message}\n`);
  process.exit(1);
});

