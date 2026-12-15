# DuckDB read_lines Extension

A DuckDB extension for reading line-based text files with line numbers and efficient subset extraction.

## Quick Start

```sql
-- Read all lines
SELECT * FROM read_lines('app.log');

-- Read specific lines (positional argument)
SELECT * FROM read_lines('app.log', '100-200');
SELECT * FROM read_lines('app.log', '42 +/-5');

-- Read last 10 lines
SELECT * FROM read_lines('app.log', '+10-');

-- Read specific lines (path-embedded)
SELECT * FROM read_lines('src/file.py:42 +/-5');

-- Read a range with named parameters
SELECT * FROM read_lines('app.log', lines := '100-200', context := 3);
```

## Functions

| Function | Description |
|----------|-------------|
| `read_lines(path)` | Read all lines from file(s), supports glob patterns |
| `read_lines(path, lines)` | Read selected lines (positional lines argument) |
| `read_lines(path, lines, trim)` | ... with content trimming (pass `NULL` for `lines` to keep all) |
| `read_lines_lateral(path[, lines[, trim]])` | Lateral join variant for per-row file paths |
| `parse_lines(text, ...)` | Parse lines from a string value |

### Output Columns

| Column | Type | Description |
|--------|------|-------------|
| `line_number` | BIGINT | 1-indexed line number |
| `content` | VARCHAR | Line content (preserves line endings) |
| `byte_offset` | BIGINT | Byte position of line start |
| `file_path` | VARCHAR | Source file path (file functions only) |

## Line Selection

Lines can be selected using the `lines` parameter or embedded in the file path.

### Line Spec Syntax

A line spec is a mini-language for selecting lines:

| Syntax | Meaning | Example |
|--------|---------|---------|
| `N` | Single line | `42` |
| `N-M` | Range (inclusive) | `10-20` |
| `N...M` | Range (alternative) | `10...20` |
| `-N` or `...N` | First N lines (head) | `-100` |
| `N-` or `N...` | From line N to end (tail) | `100-` |
| `+N` | Nth line from end | `+5` (5th from end) |
| `+N-` | Last N lines | `+10-` (last 10 lines) |
| `+N-+M` | From Nth-last to Mth-last | `+10-+5` |
| `spec +/-C` | With C lines context | `42 +/-3` |
| `spec -B +A` | With B before, A after | `42 -2 +5` |

### Path-Embedded Selection

Line specs can be embedded in the file path after a colon:

```sql
read_lines('file.py:42')           -- line 42
read_lines('file.py:10-20')        -- lines 10-20
read_lines('file.py:42 +/-3')      -- line 42 with 3 lines context
read_lines('file.py:-50')          -- first 50 lines
read_lines('file.py:100-')         -- from line 100 to end
read_lines('file.py:+10-')         -- last 10 lines
read_lines('file.py:+5')           -- 5th line from end
read_lines('file.py:+10-+5')       -- from 10th-last to 5th-last
```

If a file literally named `file.py:42` exists, it takes precedence.

### URI-Safe Path-Embedded Selection

`:` is the URI scheme separator, so the colon form above is not usable on a VFS
path (`git://...`, `s3://...`, `zim:...`). The URI fragment is: RFC 3986 3.5
defines it as separated from the rest of the URI *before* dereferencing, so a
filesystem never sees it -- and `#L10-L20` is the line anchor GitHub and GitLab
already put in the address bar.

```sql
read_lines('git://docs/SCHEMAS.md@HEAD#L11-L12')  -- lines 11-12 of the file at HEAD
read_lines('file.py#L42')                         -- line 42
read_lines('file.py#L12-24')                      -- lines 12-24
read_lines('file.py#L100-')                       -- from line 100 to end
read_lines('file.py#L42+/-3')                     -- line 42 with 3 lines context
```

`#L` (also `#l`) is only a delimiter: what follows is the same line spec grammar
as above. An `L` in front of any number is tolerated and dropped, so GitHub's
`#L123-L456` is simply the range `123-456`. A bare `#12-24` is *not* a line
spec -- the `L` is what marks a fragment as a line reference rather than some
other tool's anchor.

The [SWHID](https://www.swhid.org/specification/v1.1/6.Qualified_identifiers/)
`;lines=10-20` qualifier is deliberately **not** implemented, and this is not an
oversight. `#` is structurally reserved, `;` is not: it is an ordinary character
in a path segment, so only SWHID's own grammar makes `;lines=` detachable, and a
path really named `data;lines=2.txt` is indistinguishable from a decorated one.
The qualifier is also only coherent alongside resolution of the `swh:`
identifier it qualifies, which belongs to an extension that can resolve SWHIDs
rather than to a generic line reader. `#L...` works on a SWHID string just as it
does on any other path, so nothing is lost. A path containing `;lines=` is
treated literally.

Rules:

- The literal path is always tried first, so a file really named
  `weird#name.txt` still reads as that file.
- Per RFC 3986 the fragment starts at the *first* `#`, and a query string
  (`?...`) comes before it and stays part of the locator, since a filesystem may
  need it (presigned URLs, VFS options).
- Naming the lines twice is an error, never a silent choice: `#L...` together
  with a `lines` argument, or with a `:N-M` suffix, is rejected.
- Some filesystems parse the path themselves and *throw* on a decorated path
  instead of reporting no match. The line spec is still applied in that case;
  if no interpretation of the path resolves, that filesystem's own error is
  reported unchanged.

### Lines Parameter

The `lines` parameter accepts integers, strings, or structs:

```sql
-- Integer: single line or list
lines := 42
lines := [1, 5, 10, 20]

-- String: line spec syntax
lines := '100-200'
lines := '42 +/-3'
lines := ['-10', '100-']        -- first 10 and from 100 to end
```

### Struct Format

Structs provide named fields for complex selections:

| Field | Type | Description |
|-------|------|-------------|
| `start` | INT | Range start (with `stop`) |
| `stop` | INT | Range end (with `start`) |
| `line` | INT | Single line number |
| `lines` | INT[] | Multiple line numbers |
| `before` | INT | Lines of context before |
| `after` | INT | Lines of context after |
| `context` | INT | Symmetric context (before and after) |
| `inclusive` | BOOL | Include stop line (default: true) |

```sql
-- Range
lines := {start: 100, stop: 200}

-- Single line with context
lines := {line: 42, context: 3}

-- Multiple lines with context
lines := {lines: [10, 20, 30], before: 2, after: 5}

-- Head/tail
lines := {stop: 100}              -- first 100 lines
lines := {start: 100}             -- from line 100 to end

-- Exclusive stop (like Python range)
lines := {start: 1, stop: 11, inclusive: false}   -- lines 1-10
```

DuckDB unifies struct types, so you can mix forms in a list:

```sql
lines := [{line: 5}, {start: 10, stop: 20}, {lines: [30, 40]}]
```

## Global Parameters

| Parameter | Type | Description |
|-----------|------|-------------|
| `lines` | ANY | Line selection (see above) |
| `trim` | ANY | Content trimming (see below); also the optional third positional argument |
| `before` | BIGINT | Context lines before each selection |
| `after` | BIGINT | Context lines after each selection |
| `context` | BIGINT | Symmetric context (sets both before and after) |
| `ignore_errors` | BOOL | Skip unreadable files in glob patterns and lines that are not valid UTF-8 (skipped lines keep their line number) |

### Trimming

By default `content` preserves each line exactly, including its terminator.
The `trim` argument (third positional in `read_lines` / `read_lines_lateral`,
named in `read_lines` / `parse_lines`) transforms content only — line numbers,
byte offsets, and line selection always operate on the raw bytes, and a line
that trims to empty still appears.

| Value | Effect |
|-------|--------|
| `NULL` / `false` / `'none'` | Preserve exactly (default) |
| `true` / `'endings'` | Strip the line terminator only |
| `'right'` | Strip the terminator and trailing spaces/tabs |
| `'left'` | Strip leading spaces/tabs; terminator kept |
| `'both'` | `'left'` + `'right'` |

```sql
-- Clean lines for exact comparison
SELECT * FROM read_lines('server.log', NULL, true) WHERE content = 'ERROR';

-- Ignore indentation and trailing whitespace
SELECT * FROM read_lines('config.yaml', trim='both');
```

## Examples

### View error location from stack trace

```sql
SELECT line_number, content
FROM read_lines('src/module.py:142 +/-5');
```

### Extract log section

```sql
SELECT line_number, content
FROM read_lines('app.log', lines := '1000-1100');
```

### Head and tail

```sql
-- First 20 lines
SELECT * FROM read_lines('data.csv', lines := '-20');

-- Last 20 lines (from-end syntax)
SELECT * FROM read_lines('data.csv', lines := '+20-');

-- Last section (from line 500 onward)
SELECT * FROM read_lines('data.csv', lines := '500-');

-- 5th line from end
SELECT * FROM read_lines('data.csv', lines := '+5');

-- Lines from 10th-last to 5th-last
SELECT * FROM read_lines('data.csv', lines := '+10-+5');
```

### Find errors with context

```sql
WITH error_lines AS (
    SELECT line_number
    FROM read_lines('app.log')
    WHERE content LIKE '%ERROR%'
)
SELECT l.line_number, l.content
FROM read_lines('app.log',
    lines := (SELECT list(line_number) FROM error_lines),
    context := 2
) l;
```

### Search across files

```sql
SELECT file_path, line_number, content
FROM read_lines('logs/*.log')
WHERE content LIKE '%Exception%';
```

### Lateral join for per-row files

```sql
SELECT t.id, l.line_number, l.content
FROM my_table t,
     read_lines_lateral(t.file_path) l;
```

## Recipes

One task on each page, with its input files and real output:

- [Show the lines around each match in log files](docs/recipes/lines-around-matches.md)
- [Read the same lines from many files](docs/recipes/line-range-from-many-files.md)

## Design Notes

- **Line numbering**: 1-indexed (matches editors, grep, error messages)
- **Range bounds**: Inclusive on both ends
- **Line endings**: `\n`, `\r\n`, and lone `\r` are all separators, and each
  line's terminator is preserved in `content` (the final line keeps its lack
  of one) unless the `trim` argument says otherwise. A trailing
  terminator-final empty line is a real line: `"a\n\n"` is 2 lines, matching
  `wc -l` and `parse_lines`.
- **Line counting**: `read_lines`, `read_lines_lateral`, and `parse_lines`
  split identical bytes identically, whether the source is a file or a pipe
- **Byte offsets**: True source offsets of each line's first content byte
- **BOM**: A UTF-8 byte-order mark at the start of a source is skipped, not
  leaked into the first line (offsets remain true offsets, so line 1 of a
  BOM'd file starts at byte 3)
- **Invalid UTF-8**: A line that is not valid UTF-8 raises a clear error
  naming the file and line; with `ignore_errors=true` the line is skipped and
  keeps its line number
- **Non-seekable sources**: Pipes and streams (e.g.
  [shellfs](https://github.com/teaguesterling/duckdb_shellfs) commands) are
  read incrementally; from-end references (`'+2'`) on a pipe buffer the whole
  stream, since it cannot be rewound after counting
- **Context clamping**: Context before line 1 or after EOF is clamped
- **Short-circuit**: Scanning stops after passing all selected ranges
- **Encoding**: UTF-8

## License

MIT
