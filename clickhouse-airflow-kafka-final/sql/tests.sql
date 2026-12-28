DESCRIBE TABLE storage.russia_real_estate_clean;

SELECT
    name,
    type,
    expr
FROM system.data_skipping_indices
WHERE database = 'storage'
  AND table = 'russia_real_estate_clean';

SELECT *
FROM data_marts.russia_real_estate_region_view
LIMIT 20;

SELECT *
FROM data_marts.russia_real_estate_building_view
LIMIT 20;

SELECT
    error_reason,
    count() AS errors_count
FROM staging.russia_real_estate_errors
GROUP BY error_reason
ORDER BY errors_count DESC;

SELECT
    _error,
    _raw_message,
    error_reason
FROM staging.russia_real_estate_errors
WHERE error_reason = 'kafka_json_parse_error'
LIMIT 10;

-- все записи
SELECT
    'raw' AS layer,
    count() AS rows_count
FROM staging.russia_real_estate_raw

UNION ALL

SELECT
    'clean' AS layer,
    count() AS rows_count
FROM storage.russia_real_estate_clean

UNION ALL

SELECT
    'errors' AS layer,
    count() AS rows_count
FROM staging.russia_real_estate_errors;


SELECT count()
FROM data_marts.russia_real_estate_region_mart;

SELECT
    event_date,
    region,
    countMerge(events_cnt) AS events_count,
    sumMerge(price_sum) AS total_price,
    avgMerge(price_avg) AS average_price,
    minMerge(price_min) AS min_price,
    maxMerge(price_max) AS max_price,
    quantileTDigestMerge(0.95)(price_p95) AS p95_price
FROM data_marts.russia_real_estate_region_mart
GROUP BY
    event_date,
    region
ORDER BY
    event_date,
    region
LIMIT 20;




SELECT count()
FROM data_marts.russia_real_estate_building_mart;

SELECT
    event_date,
    building_type,
    countMerge(events_cnt) AS events_count,
    sumMerge(price_sum) AS total_price,
    avgMerge(price_avg) AS average_price,
    minMerge(price_min) AS min_price,
    maxMerge(price_max) AS max_price,
    quantileTDigestMerge(0.95)(price_p95) AS p95_price
FROM data_marts.russia_real_estate_building_mart
GROUP BY
    event_date,
    building_type
ORDER BY
    event_date,
    building_type
LIMIT 20;


EXPLAIN indexes = 1
SELECT
    region,
    count()
FROM storage.russia_real_estate_clean
WHERE area BETWEEN 40 AND 60
GROUP BY region;





EXPLAIN indexes = 1
SELECT
    region,
    toDate(event_time) AS event_date,
    count() AS events_count
FROM storage.russia_real_estate_clean
WHERE event_time >= toDateTime64(
    '2018-01-01 00:00:00', 3, 'Europe/Moscow'
)
AND event_time < toDateTime64(
    '2018-04-01 00:00:00', 3, 'Europe/Moscow'
)
GROUP BY
    region,
    event_date
SETTINGS
    optimize_use_projections = 1,
    use_query_cache = 0;


-- raw
SELECT
    region,
    toDate(event_time) AS event_date,
    count() AS events_count
FROM staging.russia_real_estate_valid_view(
    inserted_at_start = toDateTime64(
        '1970-01-01 00:00:00', 3, 'Europe/Moscow'
    ),
    inserted_at_end = toDateTime64(
        '2100-01-01 00:00:00', 3, 'Europe/Moscow'
    )
)
WHERE event_time >= toDateTime64(
    '2018-01-01 00:00:00', 3, 'Europe/Moscow'
)
AND event_time < toDateTime64(
    '2019-01-01 00:00:00', 3, 'Europe/Moscow'
)
GROUP BY
    region,
    event_date
ORDER BY
    region,
    event_date;

-- valid без индексов и проекций
SELECT
    region,
    toDate(event_time) AS event_date,
    count() AS events_count
FROM storage.russia_real_estate_clean
WHERE event_time >= toDateTime64(
    '2018-01-01 00:00:00', 3, 'Europe/Moscow'
)
AND event_time < toDateTime64(
    '2019-01-01 00:00:00', 3, 'Europe/Moscow'
)
GROUP BY
    region,
    event_date
ORDER BY
    region,
    event_date
SETTINGS
    use_query_cache = 0,
    use_skip_indexes = 0,
    optimize_use_projections = 0;


-- valid с индексами и проекцией
SELECT
    region,
    toDate(event_time) AS event_date,
    count() AS events_count
FROM storage.russia_real_estate_clean
WHERE event_time >= toDateTime64(
    '2018-01-01 00:00:00', 3, 'Europe/Moscow'
)
AND event_time < toDateTime64(
    '2019-01-01 00:00:00', 3, 'Europe/Moscow'
)
GROUP BY
    region,
    event_date
ORDER BY
    region,
    event_date
SETTINGS
    use_query_cache = 0,
    use_skip_indexes = 1,
    optimize_use_projections = 1;

-- агрегированная таблица
SELECT
    region,
    event_date,
    events_cnt
FROM data_marts.russia_real_estate_region_view
WHERE event_date >= toDate('2018-01-01')
  AND event_date < toDate('2019-01-01')
ORDER BY
    region,
    event_date
SETTINGS
    use_query_cache = 0;






SELECT
    query_id,
    query_duration_ms,
    read_rows,
    formatReadableSize(read_bytes) AS read_size,
    formatReadableSize(memory_usage) AS memory,
    result_rows
FROM system.query_log
WHERE type = 'QueryFinish'
  AND query_id IN (
  '63556139-ebfa-4bee-a44c-bd0ee78df75a',
  'd2274065-4d62-40ed-9efa-4658224ed408',
  '11df8d15-1f18-4731-af39-eeb5f9ad0c74',
  'b9839af2-fb9f-45b7-9324-1b8a56c02547' )
  
  
ORDER BY event_time;










