INSERT INTO lesson_windows
SELECT window_start, window_end, wiki, COUNT(*) AS edits
FROM TABLE(
  TUMBLE(TABLE lesson_events, DESCRIPTOR(event_time), INTERVAL '1' MINUTE)
)
WHERE bot = FALSE
GROUP BY window_start, window_end, wiki;
