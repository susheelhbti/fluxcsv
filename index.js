
'use strict';

const { Transform } = require('stream');

// ============================================================================
// DFA States
// ============================================================================

const State = {
  START:           0,
  FIELD:           1,
  QUOTED_FIELD:    2,
  QUOTE_SEEN:      3,
  SKIP_TO_NEWLINE: 4,
};

const T = {
  QUOTE:     '"',
  DELIMITER: ',',
  NEWLINE:   '\n',
  TEXT:      'TEXT',
};

// ============================================================================
// Tokenizer — raw character tokens only, zero CSV semantics
// ============================================================================

class Tokenizer {
  constructor(opts) {
    this.delimiter = opts.delimiter || ',';
    this.quote     = opts.quote     || '"';
  }

  *tokenize(chunk) {
    let i = 0;
    while (i < chunk.length) {
      const ch   = chunk[i];
      const next = chunk[i + 1] ?? null;

      if (ch === this.quote) {
        yield { type: T.QUOTE, value: ch }; i++;
      } else if (ch === this.delimiter) {
        yield { type: T.DELIMITER, value: ch }; i++;
      } else if (ch === '\n') {
        yield { type: T.NEWLINE, value: '\n' }; i++;
      } else if (ch === '\r') {
        yield { type: T.NEWLINE, value: '\n' };
        i += (next === '\n') ? 2 : 1;
      } else {
        let run = '';
        while (i < chunk.length) {
          const c = chunk[i];
          if (c === this.quote || c === this.delimiter || c === '\n' || c === '\r') break;
          run += c; i++;
        }
        yield { type: T.TEXT, value: run };
      }
    }
  }
}

// ============================================================================
// Transition table
// ============================================================================

const TRANSITIONS = {
  [State.START]: {
    [T.QUOTE]:     { to: State.QUOTED_FIELD,    action: 'QUOTE_START'        },
    [T.DELIMITER]: { to: State.START,           action: 'EMPTY_FIELD'        },
    [T.NEWLINE]:   { to: State.START,           action: 'EMPTY_ROW'          },
    [T.TEXT]:      { to: State.FIELD,           action: 'START_FIELD'        },
  },
  [State.FIELD]: {
    [T.DELIMITER]: { to: State.START,           action: 'COMPLETE_FIELD'     },
    [T.NEWLINE]:   { to: State.START,           action: 'COMPLETE_ROW'       },
    [T.TEXT]:      { to: State.FIELD,           action: 'APPEND_TEXT'        },
    [T.QUOTE]:     { to: State.FIELD,           action: 'UNEXPECTED_QUOTE'   },
  },
  [State.QUOTED_FIELD]: {
    [T.QUOTE]:     { to: State.QUOTE_SEEN,      action: 'QUOTE_ENCOUNTERED'  },
    [T.TEXT]:      { to: State.QUOTED_FIELD,    action: 'APPEND_TEXT'        },
    [T.DELIMITER]: { to: State.QUOTED_FIELD,    action: 'APPEND_TEXT'        },
    [T.NEWLINE]:   { to: State.QUOTED_FIELD,    action: 'APPEND_TEXT'        },
  },
  [State.QUOTE_SEEN]: {
    [T.QUOTE]:     { to: State.QUOTED_FIELD,    action: 'ESCAPED_QUOTE'      },
    [T.DELIMITER]: { to: State.START,           action: 'CLOSE_QUOTED_FIELD' },
    [T.NEWLINE]:   { to: State.START,           action: 'CLOSE_QUOTED_ROW'   },
    [T.TEXT]:      { to: State.FIELD,           action: 'POST_QUOTE_TEXT'    },
  },
  [State.SKIP_TO_NEWLINE]: {
    [T.NEWLINE]:   { to: State.START,           action: 'RECOVERY_COMPLETE'  },
    [T.TEXT]:      { to: State.SKIP_TO_NEWLINE, action: 'SKIP'               },
    [T.DELIMITER]: { to: State.SKIP_TO_NEWLINE, action: 'SKIP'               },
    [T.QUOTE]:     { to: State.SKIP_TO_NEWLINE, action: 'SKIP'               },
  },
};

// ============================================================================
// Core parser logic (shared by streaming Transform and sync path)
// ============================================================================

class ParserCore {
  constructor(opts) {
    this.opts = {
      delimiter:          opts.delimiter          || ',',
      quote:              opts.quote              || '"',
      headers:            opts.headers            || false,
      trim:               opts.trim               || false,
      skipEmptyLines:     opts.skipEmptyLines     || false,
      relaxQuotes:        opts.relaxQuotes        || false,
      relaxColumnCount:   opts.relaxColumnCount   || false,
      skipLinesWithError: opts.skipLinesWithError || false,
      cast:               opts.cast               || null,
    };

    this.state               = State.START;
    this.fieldBuf            = '';
    this.fieldWasQuoted      = false;
    this.rowBuf              = [];
    this.rowIndex            = 0;
    this.headerRow           = null;
    this.expectedColumnCount = null;
    this.prevWasDelimiter    = false;
    this.tokenizer           = new Tokenizer(this.opts);

    this.metrics = { rowsProcessed: 0, rowsSkipped: 0, errors: 0, startTime: Date.now() };

    // Callbacks to emit data and events
    this.onRecord  = null; // (record) => void
    this.onWarning = null; // (err | obj) => void
    this.onEvent   = null; // (name, data) => void
  }

  // Feed a string chunk
  feedChunk(chunk) {
    for (const token of this.tokenizer.tokenize(chunk)) {
      try {
        this._processToken(token);
      } catch (err) {
        if (this.opts.skipLinesWithError) {
          // Enter recovery mode and continue processing remaining tokens in this chunk
          this.enterRecovery();
        } else {
          throw err;
        }
      }
    }
  }

  // Call after all chunks have been fed
  flush() {
    // Trailing delimiter at true EOF → final empty field
    if (this.prevWasDelimiter && this.state === State.START) {
      this.rowBuf.push('');
    }

    // If we're still in error-recovery at EOF, discard the incomplete row
    if (this.state === State.SKIP_TO_NEWLINE) {
      if (this.rowBuf.length > 0 || this.fieldBuf !== '') {
        this.metrics.rowsSkipped++;
        if (this.onWarning) this.onWarning({ error: new Error('Row discarded at EOF during error recovery'), row: this.rowIndex + 1 });
      }
      this.metrics.endTime  = Date.now();
      this.metrics.duration = this.metrics.endTime - this.metrics.startTime;
      if (this.onEvent) this.onEvent('metrics', this.metrics);
      return;
    }

    if (this.state === State.QUOTED_FIELD && !this.opts.relaxQuotes) {
      throw new Error(`Unclosed quote at EOF (row ${this.rowIndex + 1})`);
    }

    // QUOTE_SEEN at EOF means closing quote was the last character: "" at end of file
    if (this.state === State.QUOTE_SEEN) {
      // The quoted field was completed; CLOSE_QUOTED_FIELD action wasn't triggered
      // because there was no following delimiter or newline. Push it now.
      this.rowBuf.push(this._semanticValue());
      // NOTE: do NOT reset fieldWasQuoted here — _finishRow needs it to distinguish
      // a genuine empty quoted field ('""') from a blank line.
      this.fieldBuf = '';
    } else if (this.state !== State.START || this.rowBuf.length > 0) {
      if (this.state !== State.START) {
        this.rowBuf.push(this._semanticValue());
      }
    }

    if (this.rowBuf.length > 0) {
      this._finishRow();
    }

    this.metrics.endTime  = Date.now();
    this.metrics.duration = this.metrics.endTime - this.metrics.startTime;
    if (this.onEvent) this.onEvent('metrics', this.metrics);
  }

  _processToken(token) {
    const transition = TRANSITIONS[this.state]?.[token.type];
    if (!transition) {
      throw new Error(
        `No transition: state=${this.state}, token=${token.type} (${JSON.stringify(token.value)})`
      );
    }

    // Before EMPTY_ROW/COMPLETE_ROW: if prev token was delimiter, push trailing empty field
    if ((transition.action === 'EMPTY_ROW' || transition.action === 'COMPLETE_ROW') &&
        this.prevWasDelimiter) {
      this.rowBuf.push('');
    }

    this.prevWasDelimiter = (token.type === T.DELIMITER);
    this._executeAction(transition.action, token);
    this.state = transition.to;
  }

  _executeAction(action, token) {
    switch (action) {
      case 'QUOTE_START':
        this.fieldBuf       = '';
        this.fieldWasQuoted = true;
        break;
      case 'START_FIELD':
        this.fieldBuf       = token.value;
        this.fieldWasQuoted = false;
        break;
      case 'APPEND_TEXT':
        this.fieldBuf += token.value;
        break;
      case 'EMPTY_FIELD':
        this.rowBuf.push('');
        break;
      case 'EMPTY_ROW':
        this._finishRow();
        break;
      case 'COMPLETE_FIELD':
        this.rowBuf.push(this._semanticValue());
        this.fieldBuf = ''; this.fieldWasQuoted = false;
        break;
      case 'COMPLETE_ROW':
        this.rowBuf.push(this._semanticValue());
        this._finishRow();
        this.fieldBuf = ''; this.fieldWasQuoted = false;
        break;
      case 'QUOTE_ENCOUNTERED':
        break;
      case 'ESCAPED_QUOTE':
        this.fieldBuf += this.opts.quote;
        break;
      case 'CLOSE_QUOTED_FIELD':
        this.rowBuf.push(this._semanticValue());
        this.fieldBuf = ''; this.fieldWasQuoted = false;
        break;
      case 'CLOSE_QUOTED_ROW':
        this.rowBuf.push(this._semanticValue());
        this._finishRow();
        this.fieldBuf = ''; this.fieldWasQuoted = false;
        break;
      case 'POST_QUOTE_TEXT':
        if (this.opts.relaxQuotes) { this.fieldBuf += token.value; }
        else throw new Error(`Text after closing quote at row ${this.rowIndex + 1}: ${JSON.stringify(token.value)}`);
        break;
      case 'UNEXPECTED_QUOTE':
        if (this.opts.relaxQuotes) { this.fieldBuf += token.value; }
        else throw new Error(`Unexpected quote in unquoted field at row ${this.rowIndex + 1}`);
        break;
      case 'RECOVERY_COMPLETE':
        this.rowBuf = []; this.fieldBuf = ''; this.fieldWasQuoted = false;
        this.metrics.rowsSkipped++;
        if (this.onEvent) this.onEvent('recovered', { row: this.rowIndex + 1 });
        break;
      case 'SKIP':
        break;
      default:
        throw new Error(`Unknown action: ${action}`);
    }
  }

  _semanticValue() {
    let value = this.fieldBuf;
    // trim applies only to unquoted fields
    if (this.opts.trim && !this.fieldWasQuoted) value = value.trim();
    // Skip cast when we're capturing the header row itself
    if (!this.opts.cast || (this.opts.headers && this.headerRow === null)) return value;
    const context = {
      column: this.headerRow
        ? (this.headerRow[this.rowBuf.length] ?? `col_${this.rowBuf.length}`)
        : this.rowBuf.length,
      row:    this.rowIndex,
      header: true,
    };
    return this.opts.cast(value, context);
  }

  _finishRow() {
    // Strip BOM from first field of very first row
    if (this.rowIndex === 0 && this.rowBuf.length > 0 && typeof this.rowBuf[0] === 'string') {
      if (this.rowBuf[0].charCodeAt(0) === 0xFEFF) this.rowBuf[0] = this.rowBuf[0].slice(1);
    }

    const isEmptyRow = this.rowBuf.length === 0 ||
                       (this.rowBuf.length === 1 && this.rowBuf[0] === '' && !this.fieldWasQuoted);
    if (isEmptyRow) { this.rowBuf = []; return; }

    // Capture header row
    if (this.opts.headers && this.headerRow === null) {
      this.headerRow = [...this.rowBuf];
      this.rowBuf    = [];
      return;
    }

    // Column-count validation (works with AND without headers)
    if (!this.opts.relaxColumnCount) {
      const expected = this.headerRow ? this.headerRow.length : this.expectedColumnCount;
      if (expected === null) {
        this.expectedColumnCount = this.rowBuf.length;
      } else if (this.rowBuf.length !== expected) {
        const err = new Error(
          `Column count mismatch at row ${this.rowIndex + 1}: expected ${expected}, got ${this.rowBuf.length}`
        );
        if (this.opts.skipLinesWithError) {
          if (this.onWarning) this.onWarning({ error: err, row: this.rowIndex + 1 });
          this.rowBuf = []; this.metrics.rowsSkipped++;
          return;
        }
        throw err;
      }
    }

    let record;
    if (this.headerRow) {
      record = {};
      for (let i = 0; i < this.rowBuf.length; i++) {
        record[this.headerRow[i] ?? `col_${i}`] = this.rowBuf[i];
      }
    } else {
      record = [...this.rowBuf];
    }

    this.rowIndex++;
    this.metrics.rowsProcessed++;
    if (this.onRecord) this.onRecord(record);
    this.rowBuf = [];
  }

  enterRecovery() {
    this.state    = State.SKIP_TO_NEWLINE;
    this.fieldBuf = '';
    this.rowBuf   = [];
    this.metrics.errors++;
    if (this.onEvent) this.onEvent('error_recovery', { row: this.rowIndex + 1 });
  }
}

// ============================================================================
// Streaming Transform (wraps ParserCore)
// ============================================================================

class PureDFAParser extends Transform {
  constructor(options = {}) {
    super({ objectMode: true });
    this._core = new ParserCore(options);
    this._core.onRecord  = record => this.push(record);
    this._core.onWarning = w      => this.emit('warning', w);
    this._core.onEvent   = (name, data) => this.emit(name, data);
  }

  _transform(chunk, _enc, cb) {
    try {
      this._core.feedChunk(chunk.toString());
      cb();
    } catch (err) {
      // feedChunk only throws when skipLinesWithError=false
      cb(err);
    }
  }

  _flush(cb) {
    try {
      this._core.flush();
      cb();
    } catch (err) {
      if (this._core.opts.skipLinesWithError) {
        this.emit('warning', err);
        this._core.metrics.rowsSkipped++;
        this._core.metrics.endTime  = Date.now();
        this._core.metrics.duration = this._core.metrics.endTime - this._core.metrics.startTime;
        this.emit('metrics', this._core.metrics);
        cb();
      } else {
        cb(err);
      }
    }
  }
}

// ============================================================================
// Public API
// ============================================================================

// Fully synchronous — no stream, no async
function parseSync(data, options = {}) {
  const core    = new ParserCore(options);
  const results = [];
  core.onRecord  = r => results.push(r);
  core.onWarning = w => { /* surfaced via error on strict mode */ };
  core.feedChunk(typeof data === 'string' ? data : data.toString());
  core.flush(); // throws synchronously on error
  return results;
}

// Promise-based
function parse(data, options = {}) {
  return new Promise((resolve, reject) => {
    const parser  = new PureDFAParser(options);
    const results = [];
    parser.on('data',  row => results.push(row));
    parser.on('end',   ()  => resolve(results));
    parser.on('error', reject);
    parser.write(data);
    parser.end();
  });
}

// Async iterator over a file path or readable stream
class CSVReader {
  constructor(source, options = {}) {
    this.source           = source;
    this.options          = options;
    this._parser          = null;
    this._pendingHandlers = [];
  }

  on(event, handler) {
    if (this._parser) { this._parser.on(event, handler); }
    else              { this._pendingHandlers.push({ event, handler }); }
    return this;
  }

  async *[Symbol.asyncIterator]() {
    this._parser = new PureDFAParser(this.options);
    for (const { event, handler } of this._pendingHandlers) {
      this._parser.on(event, handler);
    }
    if (typeof this.source === 'string') {
      const { createReadStream } = require('fs');
      createReadStream(this.source).pipe(this._parser);
    } else {
      this.source.pipe(this._parser);
    }
    for await (const row of this._parser) yield row;
  }

  async toArray() {
    const rows = [];
    for await (const row of this) rows.push(row);
    return rows;
  }
}

module.exports = { PureDFAParser, CSVReader, parse, parseSync, State };

