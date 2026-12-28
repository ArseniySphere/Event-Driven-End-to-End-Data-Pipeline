CREATE DATABASE IF NOT EXISTS staging;
CREATE DATABASE IF NOT EXISTS storage;
CREATE DATABASE IF NOT EXISTS data_marts;



-- Staging
-- Kafka Engine, queue
CREATE TABLE IF NOT EXISTS staging.russia_real_estate_queue
(
    price Nullable(String),
    date Nullable(String),
    time Nullable(String),
    geo_lat Nullable(String),
    geo_lon Nullable(String),
    region Nullable(String),
    building_type Nullable(String),
    level Nullable(String),
    levels Nullable(String),
    rooms Nullable(String),
    area Nullable(String),
    kitchen_area Nullable(String),
    object_type Nullable(String)
)
ENGINE = Kafka
SETTINGS
    kafka_broker_list = 'kafka:9092',
    kafka_topic_list = 'russia_real_estate_stream',
    kafka_group_name = 'clickhouse_russia_real_estate_group',
    kafka_format = 'JSONEachRow',
    kafka_handle_error_mode = 'stream';



-- таблица хранения сырых сообщений
CREATE TABLE IF NOT EXISTS staging.russia_real_estate_raw
(
    price Nullable(String),
    date Nullable(String),
    time Nullable(String),
    geo_lat Nullable(String),
    geo_lon Nullable(String),
    region Nullable(String),
    building_type Nullable(String),
    level Nullable(String),
    levels Nullable(String),
    rooms Nullable(String),
    area Nullable(String),
    kitchen_area Nullable(String),
    object_type Nullable(String),

    _message_timestamp Nullable(DateTime64(3, 'Europe/Moscow')),

    record_inserted_at DateTime64(3, 'Europe/Moscow')
        DEFAULT now64(3, 'Europe/Moscow'),

    _topic LowCardinality(String),
    _partition UInt64,
    _offset UInt64,

    _error Nullable(String),
    _raw_message Nullable(String)
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(record_inserted_at)
ORDER BY (record_inserted_at, _partition, _offset)
TTL toDateTime(record_inserted_at) + INTERVAL 30 DAY DELETE;




-- MV Kafka в raw
CREATE MATERIALIZED VIEW IF NOT EXISTS staging.mv_russia_real_estate_kafka
TO staging.russia_real_estate_raw
(
    price Nullable(String),
    date Nullable(String),
    time Nullable(String),
    geo_lat Nullable(String),
    geo_lon Nullable(String),
    region Nullable(String),
    building_type Nullable(String),
    level Nullable(String),
    levels Nullable(String),
    rooms Nullable(String),
    area Nullable(String),
    kitchen_area Nullable(String),
    object_type Nullable(String),

    _message_timestamp Nullable(DateTime64(3, 'Europe/Moscow')),
    record_inserted_at DateTime64(3, 'Europe/Moscow'),

    _topic LowCardinality(String),
    _partition UInt64,
    _offset UInt64,

    _error Nullable(String),
    _raw_message Nullable(String)
)
AS
SELECT
    price,
    date,
    time,
    geo_lat,
    geo_lon,
    region,
    building_type,
    level,
    levels,
    rooms,
    area,
    kitchen_area,
    object_type,

    _timestamp_ms AS _message_timestamp,

    now64(3, 'Europe/Moscow') AS record_inserted_at,

    _topic,
    _partition,
    _offset,

    _error,
    _raw_message
FROM staging.russia_real_estate_queue;


-- Таблица ошибочных данных
CREATE TABLE IF NOT EXISTS staging.russia_real_estate_errors
(
    price Nullable(String),
    date Nullable(String),
    time Nullable(String),
    geo_lat Nullable(String),
    geo_lon Nullable(String),
    region Nullable(String),
    building_type Nullable(String),
    level Nullable(String),
    levels Nullable(String),
    rooms Nullable(String),
    area Nullable(String),
    kitchen_area Nullable(String),
    object_type Nullable(String),

    _topic LowCardinality(String),
    _partition UInt64,
    _offset UInt64,

    _error Nullable(String),
    _raw_message Nullable(String),

    raw_record_inserted_at DateTime64(3, 'Europe/Moscow'),
    record_inserted_at DateTime64(3, 'Europe/Moscow')
        DEFAULT now64(3, 'Europe/Moscow'),

    error_reason LowCardinality(String),

    INDEX idx_errors_raw_inserted raw_record_inserted_at
        TYPE minmax GRANULARITY 1
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(record_inserted_at)
ORDER BY (record_inserted_at, error_reason, _partition);





-- VIEW корректных записей


CREATE OR REPLACE VIEW staging.russia_real_estate_valid_view AS
SELECT
    toDecimal64(r.price, 2) AS price,

    parseDateTime64BestEffort(
        concat(r.date, ' ', r.time),
        3,
        'Europe/Moscow'
    ) AS event_time,

    toFloat64(r.geo_lat) AS geo_lat,
    toFloat64(r.geo_lon) AS geo_lon,
    toUInt32(r.region) AS region,

    CAST(
        toUInt8(r.building_type),
        'Enum8(\'code_0\' = 0, \'code_1\' = 1, \'code_2\' = 2, \'code_3\' = 3, \'code_4\' = 4, \'code_5\' = 5)'
    ) AS building_type,

    toUInt8(r.level) AS level,
    toUInt8(r.levels) AS levels,
    toInt16(r.rooms) AS rooms,
    toFloat64(r.area) AS area,
    toFloat64(r.kitchen_area) AS kitchen_area,

    CAST(
        toUInt8(r.object_type),
        'Enum8(\'code_1\' = 1, \'code_11\' = 11)'
    ) AS object_type,

    r.record_inserted_at AS raw_record_inserted_at

FROM staging.russia_real_estate_raw AS r

WHERE
    r.record_inserted_at >=
        {inserted_at_start:DateTime64(3, 'Europe/Moscow')}

    AND r.record_inserted_at <
        {inserted_at_end:DateTime64(3, 'Europe/Moscow')}

    AND (r._error IS NULL OR r._error = '')

    AND r.price IS NOT NULL AND r.price != ''
    AND r.date IS NOT NULL AND r.date != ''
    AND r.time IS NOT NULL AND r.time != ''
    AND r.geo_lat IS NOT NULL AND r.geo_lat != ''
    AND r.geo_lon IS NOT NULL AND r.geo_lon != ''
    AND r.region IS NOT NULL AND r.region != ''
    AND r.building_type IS NOT NULL AND r.building_type != ''
    AND r.level IS NOT NULL AND r.level != ''
    AND r.levels IS NOT NULL AND r.levels != ''
    AND r.rooms IS NOT NULL AND r.rooms != ''
    AND r.area IS NOT NULL AND r.area != ''
    AND r.kitchen_area IS NOT NULL AND r.kitchen_area != ''
    AND r.object_type IS NOT NULL AND r.object_type != ''

    AND parseDateTime64BestEffortOrNull(
        concat(r.date, ' ', r.time),
        3,
        'Europe/Moscow'
    ) IS NOT NULL

    AND toDecimal64OrNull(r.price, 2) IS NOT NULL
    AND toFloat64OrNull(r.geo_lat) IS NOT NULL
    AND toFloat64OrNull(r.geo_lon) IS NOT NULL
    AND toUInt32OrNull(r.region) IS NOT NULL
    AND toUInt8OrNull(r.building_type) IS NOT NULL
    AND toUInt8OrNull(r.level) IS NOT NULL
    AND toUInt8OrNull(r.levels) IS NOT NULL
    AND toInt16OrNull(r.rooms) IS NOT NULL
    AND toFloat64OrNull(r.area) IS NOT NULL
    AND toFloat64OrNull(r.kitchen_area) IS NOT NULL
    AND toUInt8OrNull(r.object_type) IS NOT NULL

    AND toDecimal64OrNull(r.price, 2) > 0
    AND toFloat64OrNull(r.geo_lat) BETWEEN -90 AND 90
    AND toFloat64OrNull(r.geo_lon) BETWEEN -180 AND 180
    AND toUInt32OrNull(r.region) > 0
    AND toUInt8OrNull(r.building_type) BETWEEN 0 AND 5
    AND toUInt8OrNull(r.object_type) IN (1, 11)
    AND toInt16OrNull(r.rooms) >= -1
    AND toFloat64OrNull(r.area) > 0
    AND toFloat64OrNull(r.kitchen_area) >= 0
    AND toFloat64OrNull(r.kitchen_area) <= toFloat64OrNull(r.area)
    AND toUInt8OrNull(r.level) > 0
    AND toUInt8OrNull(r.levels) > 0
    AND toUInt8OrNull(r.level) <= toUInt8OrNull(r.levels);

    
    
    
    

-- view ошибочных записей
CREATE VIEW IF NOT EXISTS staging.russia_real_estate_errors_view AS

SELECT
    price,
    date,
    time,
    geo_lat,
    geo_lon,
    region,
    building_type,
    level,
    levels,
    rooms,
    area,
    kitchen_area,
    object_type,

    _topic,
    _partition,
    _offset,

    _error,
    _raw_message,

    record_inserted_at AS raw_record_inserted_at,

    multiIf(

        _error IS NOT NULL AND _error != '',
        'kafka_json_parse_error',

        price IS NULL OR price = ''
        OR date IS NULL OR date = ''
        OR time IS NULL OR time = ''
        OR geo_lat IS NULL OR geo_lat = ''
        OR geo_lon IS NULL OR geo_lon = ''
        OR region IS NULL OR region = ''
        OR building_type IS NULL OR building_type = ''
        OR level IS NULL OR level = ''
        OR levels IS NULL OR levels = ''
        OR rooms IS NULL OR rooms = ''
        OR area IS NULL OR area = ''
        OR kitchen_area IS NULL OR kitchen_area = ''
        OR object_type IS NULL OR object_type = '',
        'missing_required_field',

        parseDateTime64BestEffortOrNull(
            concat(date, ' ', time),
            3,
            'Europe/Moscow'
        ) IS NULL,
        'invalid_event_time',

        toDecimal64OrNull(price, 2) IS NULL
        OR toDecimal64OrNull(price, 2) <= 0,
        'invalid_price',

        toFloat64OrNull(geo_lat) IS NULL
        OR toFloat64OrNull(geo_lon) IS NULL
        OR toFloat64OrNull(geo_lat) NOT BETWEEN -90 AND 90
        OR toFloat64OrNull(geo_lon) NOT BETWEEN -180 AND 180,
        'invalid_coordinates',

        toUInt32OrNull(region) IS NULL
        OR toUInt32OrNull(region) = 0,
        'invalid_region',

        toUInt8OrNull(building_type) IS NULL
        OR toUInt8OrNull(building_type) NOT BETWEEN 0 AND 5,
        'invalid_building_type',
        
        toUInt8OrNull(object_type) IS NULL
        OR toUInt8OrNull(object_type) NOT IN (1, 11),
        'invalid_object_type',

        toInt16OrNull(rooms) IS NULL
        OR toInt16OrNull(rooms) < -1,
        'invalid_rooms',

        toFloat64OrNull(area) IS NULL
        OR toFloat64OrNull(area) <= 0,
        'invalid_area',

        toFloat64OrNull(kitchen_area) IS NULL
        OR toFloat64OrNull(kitchen_area) < 0
        OR toFloat64OrNull(area) IS NULL
        OR toFloat64OrNull(kitchen_area) > toFloat64OrNull(area),
        'invalid_kitchen_area',

        toUInt8OrNull(level) IS NULL
        OR toUInt8OrNull(levels) IS NULL
        OR toUInt8OrNull(level) = 0
        OR toUInt8OrNull(levels) = 0
        OR toUInt8OrNull(level) > toUInt8OrNull(levels),
        'invalid_floor',

        'unknown_validation_error'

    ) AS error_reason

FROM staging.russia_real_estate_raw

WHERE
    record_inserted_at >=
        {inserted_at_start:DateTime64(3, 'Europe/Moscow')}

    AND record_inserted_at <
        {inserted_at_end:DateTime64(3, 'Europe/Moscow')}

    AND
    (
        _error IS NOT NULL AND _error != ''

        OR price IS NULL OR price = ''
        OR date IS NULL OR date = ''
        OR time IS NULL OR time = ''
        OR geo_lat IS NULL OR geo_lat = ''
        OR geo_lon IS NULL OR geo_lon = ''
        OR region IS NULL OR region = ''
        OR building_type IS NULL OR building_type = ''
        OR level IS NULL OR level = ''
        OR levels IS NULL OR levels = ''
        OR rooms IS NULL OR rooms = ''
        OR area IS NULL OR area = ''
        OR kitchen_area IS NULL OR kitchen_area = ''
        OR object_type IS NULL OR object_type = ''

        OR parseDateTime64BestEffortOrNull(
            concat(date, ' ', time),
            3,
            'Europe/Moscow'
        ) IS NULL

        OR toDecimal64OrNull(price, 2) IS NULL
        OR toDecimal64OrNull(price, 2) <= 0

        OR toFloat64OrNull(geo_lat) IS NULL
        OR toFloat64OrNull(geo_lon) IS NULL
        OR toFloat64OrNull(geo_lat) NOT BETWEEN -90 AND 90
        OR toFloat64OrNull(geo_lon) NOT BETWEEN -180 AND 180

        OR toUInt32OrNull(region) IS NULL
        OR toUInt32OrNull(region) = 0

        OR toUInt8OrNull(building_type) IS NULL
        OR toUInt8OrNull(building_type) NOT BETWEEN 0 AND 5

        OR toUInt8OrNull(object_type) IS NULL
        OR toUInt8OrNull(object_type) NOT IN (1, 11)

        OR toInt16OrNull(rooms) IS NULL
        OR toInt16OrNull(rooms) < -1

        OR toFloat64OrNull(area) IS NULL
        OR toFloat64OrNull(area) <= 0

        OR toFloat64OrNull(kitchen_area) IS NULL
        OR toFloat64OrNull(kitchen_area) < 0
        OR toFloat64OrNull(area) IS NULL
        OR toFloat64OrNull(kitchen_area) > toFloat64OrNull(area)

        OR toUInt8OrNull(level) IS NULL
        OR toUInt8OrNull(levels) IS NULL
        OR toUInt8OrNull(level) = 0
        OR toUInt8OrNull(levels) = 0
        OR toUInt8OrNull(level) > toUInt8OrNull(levels)
    );
        
        
        

-- Storage
-- очищенные данные
CREATE TABLE IF NOT EXISTS storage.russia_real_estate_clean
(
    price Decimal(18, 2),

    event_time DateTime64(3, 'Europe/Moscow'),

    geo_lat Float64,
    geo_lon Float64,

    region UInt32,
    building_type Enum8(
    'code_0' = 0,
    'code_1' = 1,
    'code_2' = 2,
    'code_3' = 3,
    'code_4' = 4,
    'code_5' = 5),

    level UInt8,
    levels UInt8,

    rooms Int16,

    area Float64,
    kitchen_area Float64,

    object_type Enum8(
    'code_1' = 1,
    'code_11' = 11),

    raw_record_inserted_at DateTime64(3, 'Europe/Moscow'),

    record_inserted_at DateTime64(3, 'Europe/Moscow')
        DEFAULT now64(3, 'Europe/Moscow'),

    INDEX idx_area area TYPE minmax GRANULARITY 4,

    INDEX idx_raw_inserted raw_record_inserted_at
        TYPE minmax GRANULARITY 1,

    PROJECTION by_event_time_region
    (
        SELECT
        event_time,
        region
    ORDER BY (event_time, region)
    )
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(event_time)
ORDER BY (region, building_type, event_time);





-- Data mart


-- аналитика по регионам
CREATE TABLE IF NOT EXISTS data_marts.russia_real_estate_region_mart
(
    event_date Date,
    region UInt32,

    events_cnt AggregateFunction(count),

    price_sum AggregateFunction(sum, Decimal(18, 2)),
    price_avg AggregateFunction(avg, Float64),

    price_min AggregateFunction(min, Decimal(18, 2)),
    price_max AggregateFunction(max, Decimal(18, 2)),

    price_p95 AggregateFunction(quantileTDigest(0.95), Float64)
)
ENGINE = AggregatingMergeTree
ORDER BY (event_date, region);


CREATE MATERIALIZED VIEW IF NOT EXISTS
    data_marts.mv_russia_real_estate_region_mart

TO data_marts.russia_real_estate_region_mart
(
    event_date Date,
    region UInt32,

    events_cnt AggregateFunction(count),

    price_sum AggregateFunction(sum, Decimal(18, 2)),
    price_avg AggregateFunction(avg, Float64),

    price_min AggregateFunction(min, Decimal(18, 2)),
    price_max AggregateFunction(max, Decimal(18, 2)),

    price_p95 AggregateFunction(quantileTDigest(0.95), Float64)
)
AS
SELECT
    toDate(event_time) AS event_date,

    region,

    countState() AS events_cnt,

    sumState(price) AS price_sum,

    avgState(toFloat64(price)) AS price_avg,

    minState(price) AS price_min,

    maxState(price) AS price_max,

    quantileTDigestState(0.95)(
        toFloat64(price)
    ) AS price_p95

FROM storage.russia_real_estate_clean

GROUP BY
    event_date,
    region;


-- Представление для чтения витрины

CREATE VIEW IF NOT EXISTS
    data_marts.russia_real_estate_region_view

AS
SELECT
    event_date,
    region,

    countMerge(events_cnt) AS events_cnt,

    sumMerge(price_sum) AS price_sum,

    avgMerge(price_avg) AS price_avg,

    minMerge(price_min) AS price_min,

    maxMerge(price_max) AS price_max,

    quantileTDigestMerge(0.95)(price_p95) AS price_p95

FROM data_marts.russia_real_estate_region_mart

GROUP BY
    event_date,
    region;






-- аналитика по типам зданий
CREATE TABLE IF NOT EXISTS
    data_marts.russia_real_estate_building_mart
(
    event_date Date,
    building_type Enum8(
    'code_0' = 0,
    'code_1' = 1,
    'code_2' = 2,
    'code_3' = 3,
    'code_4' = 4,
    'code_5' = 5
),

    events_cnt AggregateFunction(count),

    price_sum AggregateFunction(sum, Decimal(18, 2)),
    price_avg AggregateFunction(avg, Float64),

    price_min AggregateFunction(min, Decimal(18, 2)),
    price_max AggregateFunction(max, Decimal(18, 2)),

    price_p95 AggregateFunction(quantileTDigest(0.95), Float64)
)
ENGINE = AggregatingMergeTree
ORDER BY (event_date, building_type);


CREATE MATERIALIZED VIEW IF NOT EXISTS
    data_marts.mv_russia_real_estate_building_mart

TO data_marts.russia_real_estate_building_mart
(
    event_date Date,

    building_type Enum8(
        'code_0' = 0,
        'code_1' = 1,
        'code_2' = 2,
        'code_3' = 3,
        'code_4' = 4,
        'code_5' = 5
    ),

    events_cnt AggregateFunction(count),

    price_sum AggregateFunction(sum, Decimal(18, 2)),
    price_avg AggregateFunction(avg, Float64),

    price_min AggregateFunction(min, Decimal(18, 2)),
    price_max AggregateFunction(max, Decimal(18, 2)),

    price_p95 AggregateFunction(quantileTDigest(0.95), Float64)
)
AS
SELECT
    toDate(event_time) AS event_date,

    building_type,

    countState() AS events_cnt,

    sumState(price) AS price_sum,

    avgState(toFloat64(price)) AS price_avg,

    minState(price) AS price_min,

    maxState(price) AS price_max,

    quantileTDigestState(0.95)(
        toFloat64(price)
    ) AS price_p95

FROM storage.russia_real_estate_clean

GROUP BY
    event_date,
    building_type;


-- Представление для чтения витрины


CREATE VIEW IF NOT EXISTS
    data_marts.russia_real_estate_building_view

AS
SELECT
    event_date,
    building_type,

    countMerge(events_cnt) AS events_cnt,

    sumMerge(price_sum) AS price_sum,

    avgMerge(price_avg) AS price_avg,

    minMerge(price_min) AS price_min,

    maxMerge(price_max) AS price_max,

    quantileTDigestMerge(0.95)(price_p95) AS price_p95

FROM data_marts.russia_real_estate_building_mart

GROUP BY
    event_date,
    building_type;




        


        

