-- Лаборатория, база truth.
-- Эталон: что на самом деле произошло на стороне симулятора биржи. Сервисы DSP эту таблицу не читают.
CREATE DATABASE IF NOT EXISTS truth;

CREATE TABLE IF NOT EXISTS truth.auctions
(
    run_id              LowCardinality(String),
    sent_at             DateTime64(6, 'UTC'),
    request_id          String,
    outcome             Enum8('timeout' = 1, 'nobid' = 2, 'invalid' = 3, 'lost' = 4, 'won' = 5),
    latency_us          UInt32,                       -- от времени по расписанию, а не от отправки
    bid_id              UUID,
    campaign_id         UInt32,
    bid_price_micros    Int64,
    competitor_micros   Int64,                        -- лучшая чужая ставка
    floor_micros        Int64,
    competitor_mu       Float32,                      -- ln медианы чужой ставки в микроединицах: истинное распределение,
    competitor_sigma    Float32,                      -- по нему считается наилучшая цена
    clear_price_micros  Int64,
    billed              UInt8,
    clicked             UInt8,
    converted           UInt8,
    true_ctr            Float32,                      -- скрытая вероятность, по ней судим модель
    true_cvr            Float32
)
ENGINE = MergeTree
PARTITION BY run_id
ORDER BY (sent_at, request_id);
