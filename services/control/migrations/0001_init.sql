-- Сервис control, база control: клиенты, кампании, объявления, сегменты, ключи доступа, исходящие изменения.
-- Другие сервисы эту базу не читают: изменения уходят в топик campaign.updates через outbox.
-- Деньги везде bigint в микроединицах валюты (1 рубль = 1 000 000). Проверено на PostgreSQL 16.

CREATE TABLE advertiser (
    id              integer     GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    name            text        NOT NULL CHECK (name <> ''),
    timezone        text        NOT NULL DEFAULT 'Europe/Moscow',
    currency        char(3)     NOT NULL DEFAULT 'RUB',
    status          text        NOT NULL DEFAULT 'active' CHECK (status IN ('active', 'paused', 'blocked')),
    created_at      timestamptz NOT NULL DEFAULT now(),
    updated_at      timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE campaign (
    id                    integer     GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    advertiser_id         integer     NOT NULL REFERENCES advertiser (id),
    name                  text        NOT NULL CHECK (name <> ''),
    status                text        NOT NULL DEFAULT 'draft' CHECK (status IN ('draft', 'active', 'paused', 'archived')),
    goal                  text        NOT NULL CHECK (goal IN ('cpm', 'cpc', 'cpa')),
    goal_price_micros     bigint      NOT NULL CHECK (goal_price_micros > 0),   -- cpm: за 1000 показов; cpc: за клик; cpa: за действие
    max_bid_micros        bigint      NOT NULL CHECK (max_bid_micros > 0),      -- предел ставки за ОДИН показ
    daily_budget_micros   bigint      NOT NULL CHECK (daily_budget_micros > 0),
    total_budget_micros   bigint      CHECK (total_budget_micros > 0),
    pacing                text        NOT NULL DEFAULT 'even' CHECK (pacing IN ('even', 'asap')),
    freq_count            smallint    CHECK (freq_count BETWEEN 1 AND 100),
    freq_hours            smallint    CHECK (freq_hours IN (1, 24, 168)),
    targeting             jsonb       NOT NULL DEFAULT '{}'::jsonb CHECK (jsonb_typeof(targeting) = 'object'),
    starts_at             timestamptz NOT NULL,
    ends_at               timestamptz,
    version               bigint      NOT NULL DEFAULT 1,
    created_at            timestamptz NOT NULL DEFAULT now(),
    updated_at            timestamptz NOT NULL DEFAULT now(),
    CHECK ((freq_count IS NULL) = (freq_hours IS NULL)),
    CHECK (ends_at IS NULL OR ends_at > starts_at)
);
CREATE INDEX campaign_live ON campaign (status, starts_at) WHERE status = 'active';
CREATE INDEX campaign_by_advertiser ON campaign (advertiser_id);

CREATE TABLE creative (
    id             integer     GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    campaign_id    integer     NOT NULL REFERENCES campaign (id),
    width          smallint    NOT NULL CHECK (width BETWEEN 1 AND 10000),
    height         smallint    NOT NULL CHECK (height BETWEEN 1 AND 10000),
    image_url      text        NOT NULL CHECK (image_url LIKE 'https://%'),
    landing_url    text        NOT NULL CHECK (landing_url LIKE 'https://%'),
    adomain        text        NOT NULL,
    iab_categories text[]      NOT NULL DEFAULT '{}',
    erid           text,                                   -- маркировка рекламы в РФ, в лаборатории необязательна
    moderation     text        NOT NULL DEFAULT 'pending' CHECK (moderation IN ('pending', 'approved', 'rejected')),
    created_at     timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX creative_by_campaign ON creative (campaign_id);

CREATE TABLE segment (
    id             integer     GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    advertiser_id  integer     NOT NULL REFERENCES advertiser (id),
    name           text        NOT NULL,
    source         text        NOT NULL CHECK (source IN ('pixel', 'upload')),
    ttl_days       smallint    NOT NULL DEFAULT 90 CHECK (ttl_days BETWEEN 1 AND 365),
    UNIQUE (advertiser_id, name)
);

-- Загруженный список пользователей: файл лежит в объектном хранилище, в профили его переносит сервис profiler.
CREATE TABLE segment_upload (
    id          bigint      GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    segment_id  integer     REFERENCES segment (id),        -- NULL: в файле у каждого пользователя свой список сегментов
    path        text        NOT NULL CHECK (path LIKE 'uploads/segments/%'),
    created_at  timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE api_key (
    id             integer     GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    advertiser_id  integer     REFERENCES advertiser (id),  -- NULL у администратора
    role           text        NOT NULL CHECK (role IN ('admin', 'advertiser')),
    key_sha256     bytea       NOT NULL UNIQUE CHECK (length(key_sha256) = 32),
    created_at     timestamptz NOT NULL DEFAULT now(),
    revoked_at     timestamptz,
    CHECK ((role = 'admin') = (advertiser_id IS NULL))
);

CREATE TABLE audit_log (
    id          bigint      GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    at          timestamptz NOT NULL DEFAULT now(),
    api_key_id  integer     REFERENCES api_key (id),
    action      text        NOT NULL,
    entity      text        NOT NULL,
    entity_id   bigint      NOT NULL,
    before      jsonb,
    after       jsonb
);

-- Изменения пишутся в одной транзакции с самим объектом, публикатор читает их отсюда в Kafka.
CREATE TABLE outbox (
    id            bigint      GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    topic         text        NOT NULL,
    key           bytea       NOT NULL,
    payload       bytea       NOT NULL,
    created_at    timestamptz NOT NULL DEFAULT now(),
    published_at  timestamptz
);
CREATE INDEX outbox_unpublished ON outbox (id) WHERE published_at IS NULL;
