CREATE TEMPORARY VIEW shopil_valid_events AS
SELECT event_id, kind, event_time, product_id, amount_cents, rating, `text`
FROM shopil_events_dedup
WHERE product_id IS NOT NULL
  AND (
    (kind = 'order' AND amount_cents IS NOT NULL AND amount_cents >= 0)
    OR
    (kind = 'review' AND rating BETWEEN 1 AND 5
      AND `text` IS NOT NULL AND CHAR_LENGTH(TRIM(`text`)) > 0)
  );
