-- Сервис analytics, база analytics: события, лог ставок, выборка запросов, отчёты.
-- Другие сервисы в ClickHouse не ходят: отчёты и суммы отдаёт ReportService, выборки для обучения лежат файлами.
-- Повторы из Kafka и дубли биржи убирает ReplacingMergeTree: ключ сортировки включает bid_id,
-- а партиция строится по времени ставки из токена, поэтому дубль всегда попадает в ту же партицию.
-- Суммы читать через FINAL или из report_minute.

CREATE DATABASE IF NOT EXISTS analytics;

CREATE TABLE IF NOT EXISTS analytics.events
(
    event_type          Enum8('win' = 1, 'bill' = 2, 'imp' = 3, 'click' = 4, 'conv' = 5, 'pixel' = 6),
    bid_id              UUID,
    received_at         DateTime64(3, 'UTC'),
    bid_at              DateTime64(3, 'UTC'),
    budget_day          UInt32,                       -- yyyymmdd в часовом поясе клиента
    exchange_id         UInt16,
    advertiser_id       UInt32,
    campaign_id         UInt32,
    creative_id         UInt32,
    bid_price_micros    Int64,
    clear_price_micros  Int64,
    value_micros        Int64,                        -- сумма заказа для conv
    suspicious          UInt8,                        -- цена списания выше ставки
    run_id              LowCardinality(String)
)
ENGINE = ReplacingMergeTree
PARTITION BY toDate(bid_at)
ORDER BY (advertiser_id, campaign_id, event_type, bid_id)
TTL toDate(bid_at) + INTERVAL 30 DAY;

CREATE TABLE IF NOT EXISTS analytics.bids
(
    bid_id            UUID,
    request_id        String,
    bid_at            DateTime64(3, 'UTC'),
    exchange_id       UInt16,
    advertiser_id     UInt32,
    campaign_id       UInt32,
    creative_id       UInt32,
    price_micros      Int64,                          -- за один показ
    value_micros      Int64,                          -- ожидаемая ценность показа
    floor_micros      Int64,
    pctr              Float32,
    pcvr              Float32,
    pwin              Float32,
    explore           UInt8,                          -- 1 = ставка исследования
    pace_ppm          UInt32,
    model_version     UInt32,
    snapshot_version  UInt64,
    features          Array(UInt32) CODEC(ZSTD(1)),   -- индексы весов, которые видел бидер
    domain            LowCardinality(String),
    region            LowCardinality(String),
    device_type       UInt8,
    width             UInt16,
    height            UInt16,
    engine_us         UInt32,                         -- время внутри бидера
    run_id            LowCardinality(String)
)
ENGINE = ReplacingMergeTree
PARTITION BY toDate(bid_at)
ORDER BY (toStartOfHour(bid_at), bid_id)
TTL toDate(bid_at) + INTERVAL 30 DAY;

-- Выборка входящих запросов: прогноз трафика и воспроизведение нагрузки.
CREATE TABLE IF NOT EXISTS analytics.request_samples
(
    received_at  DateTime64(3, 'UTC'),
    exchange_id  UInt16,
    nobid_reason LowCardinality(String),
    body         String CODEC(ZSTD(3)),
    run_id       LowCardinality(String)
)
ENGINE = MergeTree
PARTITION BY toDate(received_at)
ORDER BY (exchange_id, received_at)
TTL toDate(received_at) + INTERVAL 7 DAY;

-- Отчёт по минутам. Представление раз в минуту пересчитывает последние два часа и добавляет
-- новую версию строк; читать с FINAL. Повторный запуск ничего не удваивает.
CREATE TABLE IF NOT EXISTS analytics.report_minute
(
    minute         DateTime('UTC'),
    advertiser_id  UInt32,
    campaign_id    UInt32,
    creative_id    UInt32,
    exchange_id    UInt16,
    wins           UInt64,
    bills          UInt64,
    imps           UInt64,
    clicks         UInt64,
    convs          UInt64,
    spend_micros   Int64,
    version        DateTime('UTC')
)
ENGINE = ReplacingMergeTree(version)
PARTITION BY toDate(minute)
ORDER BY (advertiser_id, campaign_id, minute, creative_id, exchange_id);

CREATE MATERIALIZED VIEW IF NOT EXISTS analytics.report_minute_mv
REFRESH EVERY 1 MINUTE APPEND TO analytics.report_minute
AS SELECT
    toStartOfMinute(toDateTime(bid_at, 'UTC'))          AS minute,
    advertiser_id, campaign_id, creative_id, exchange_id,
    countIf(event_type = 'win')                         AS wins,
    countIf(event_type = 'bill')                        AS bills,
    countIf(event_type = 'imp')                         AS imps,
    countIf(event_type = 'click')                       AS clicks,
    countIf(event_type = 'conv')                        AS convs,
    sumIf(clear_price_micros, event_type = 'bill')      AS spend_micros,
    now('UTC')                                          AS version
FROM analytics.events FINAL
WHERE bid_at >= toStartOfMinute(now('UTC') - INTERVAL 2 HOUR)
GROUP BY minute, advertiser_id, campaign_id, creative_id, exchange_id;

-- Конверсии приходят с опозданием до нескольких дней: раз в час пересчитываем 31 день.
CREATE MATERIALIZED VIEW IF NOT EXISTS analytics.report_late_mv
REFRESH EVERY 1 HOUR APPEND TO analytics.report_minute
AS SELECT
    toStartOfMinute(toDateTime(bid_at, 'UTC'))          AS minute,
    advertiser_id, campaign_id, creative_id, exchange_id,
    countIf(event_type = 'win')                         AS wins,
    countIf(event_type = 'bill')                        AS bills,
    countIf(event_type = 'imp')                         AS imps,
    countIf(event_type = 'click')                       AS clicks,
    countIf(event_type = 'conv')                        AS convs,
    sumIf(clear_price_micros, event_type = 'bill')      AS spend_micros,
    now('UTC')                                          AS version
FROM analytics.events FINAL
WHERE bid_at >= now('UTC') - INTERVAL 31 DAY AND bid_at < toStartOfMinute(now('UTC') - INTERVAL 2 HOUR)
GROUP BY minute, advertiser_id, campaign_id, creative_id, exchange_id
HAVING max(received_at) >= now('UTC') - INTERVAL 2 HOUR;
