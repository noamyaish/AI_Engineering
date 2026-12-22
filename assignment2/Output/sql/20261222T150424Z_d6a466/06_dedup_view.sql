CREATE TEMPORARY VIEW shopil_events_dedup AS
SELECT event_id, kind, event_time, product_id, amount_cents, rating, `text`, proc_time
FROM (
  SELECT *,
    ROW_NUMBER() OVER (PARTITION BY event_id ORDER BY proc_time ASC) AS row_num
  FROM shopil_events
)
WHERE row_num = 1;
