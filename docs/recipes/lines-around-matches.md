# Show the lines around each match in log files

Use this to see what happened before and after an error.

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
CREATE TABLE log AS
FROM read_lines('logs/*.log', trim := true);

SELECT m.file_path, m.line_number AS match_line, l.line_number, l.content
FROM log m
JOIN log l ON l.file_path = m.file_path
          AND l.line_number BETWEEN m.line_number - 2 AND m.line_number + 2
WHERE m.content LIKE '%ERROR%'
ORDER BY m.file_path, match_line, l.line_number;

-- One file: give the line numbers to read_lines in a variable.
SET VARIABLE hits = (
  SELECT list(line_number) FROM read_lines('logs/api.log') WHERE content LIKE '%ERROR%'
);
SELECT line_number, content
FROM read_lines('logs/api.log', lines := getvariable('hits'), context := 1, trim := true);
```

## Output

```text
┌─────────────────┬────────────┬─────────────┬─────────────────────────────────┐
│    file_path    │ match_line │ line_number │             content             │
├─────────────────┼────────────┼─────────────┼─────────────────────────────────┤
│ logs/api.log    │ 6          │ 4           │ 10:04:00 INFO request 4         │
│ logs/api.log    │ 6          │ 5           │ 10:05:00 INFO request 5         │
│ logs/api.log    │ 6          │ 6           │ 10:06:00 ERROR database timeout │
│ logs/api.log    │ 6          │ 7           │ 10:07:00 INFO request 7         │
│ logs/api.log    │ 6          │ 8           │ 10:08:00 INFO request 8         │
│ logs/worker.log │ 3          │ 1           │ 10:00:00 INFO start             │
│ logs/worker.log │ 3          │ 2           │ 10:00:05 INFO job 1             │
│ logs/worker.log │ 3          │ 3           │ 10:00:09 ERROR disk full        │
│ logs/worker.log │ 3          │ 4           │ 10:00:10 INFO retry             │
└─────────────────┴────────────┴─────────────┴─────────────────────────────────┘
┌─────────────┬─────────────────────────────────┐
│ line_number │             content             │
├─────────────┼─────────────────────────────────┤
│ 5           │ 10:05:00 INFO request 5         │
│ 6           │ 10:06:00 ERROR database timeout │
│ 7           │ 10:07:00 INFO request 7         │
└─────────────┴─────────────────────────────────┘
```

## Notes and limits

- `content` keeps the line ending unless you pass `trim := true`.
- A table function takes no subquery, so the second form puts the line numbers in a variable.
- Use the second form for one file. With a pattern, the same line numbers apply to each file (not tested on this page).

Combines with: `duck_hunt`, to find the errors instead of `LIKE` (not tested on this page).

Tested on DuckDB 2.0.1, read_lines 0.4.3 (community builds).
