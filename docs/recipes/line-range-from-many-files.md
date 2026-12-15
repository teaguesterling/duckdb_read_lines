# Read the same lines from many files

Use this for headers, first rows or the last lines of each file.

## Install

```sql
INSTALL read_lines FROM community;
LOAD read_lines;
```

## Make the input

```bash
mkdir logs
for i in $(seq 1 12); do printf '10:%02d:00 INFO request %d\n' $i $i; done > logs/api.log
sed -i '6s/.*/10:06:00 ERROR database timeout/' logs/api.log
printf '10:00:00 INFO start\n10:00:05 INFO job 1\n10:00:09 ERROR disk full\n10:00:10 INFO retry\n' > logs/worker.log
```

## Query

```sql
-- The first two lines of each file
SELECT file_path, line_number, content
FROM read_lines('logs/*.log', lines := '1-2', trim := true)
ORDER BY file_path, line_number;

-- The last two lines of each file
SELECT file_path, line_number, content
FROM read_lines('logs/*.log', lines := '+2-', trim := true)
ORDER BY file_path, line_number;
```

## Output

```text
┌─────────────────┬─────────────┬─────────────────────────┐
│    file_path    │ line_number │         content         │
├─────────────────┼─────────────┼─────────────────────────┤
│ logs/api.log    │ 1           │ 10:01:00 INFO request 1 │
│ logs/api.log    │ 2           │ 10:02:00 INFO request 2 │
│ logs/worker.log │ 1           │ 10:00:00 INFO start     │
│ logs/worker.log │ 2           │ 10:00:05 INFO job 1     │
└─────────────────┴─────────────┴─────────────────────────┘
┌─────────────────┬─────────────┬──────────────────────────┐
│    file_path    │ line_number │         content          │
├─────────────────┼─────────────┼──────────────────────────┤
│ logs/api.log    │ 11          │ 10:11:00 INFO request 11 │
│ logs/api.log    │ 12          │ 10:12:00 INFO request 12 │
│ logs/worker.log │ 3           │ 10:00:09 ERROR disk full │
│ logs/worker.log │ 4           │ 10:00:10 INFO retry      │
└─────────────────┴─────────────┴──────────────────────────┘
```

## Notes and limits

- `'1-2'` is a range and `'+2-'` is the last two lines. `'6 +/-2'` is line 6 with two lines on each side (not tested on this page).
- A list such as `['1', '+1']` selects several parts of each file (not tested on this page).
- The pattern can be a glob. `file_path` says which file a row comes from.

Combines with: `duck_tails`, to read lines of a file at an old commit (not tested on this page).

Tested on DuckDB 2.0.1, read_lines 0.4.3 (community builds).
