-- Сервис billing, база billing: счета клиентов, пополнения, проводки, ежедневный пересчёт.
-- Другие сервисы эту базу не читают: лимит клиента уходит в топик account.updates через outbox.
-- Деньги везде bigint в микроединицах валюты (1 рубль = 1 000 000). Проверено на PostgreSQL 16.

-- Лимит клиента: сумма всех пополнений. Номер клиента выдаёт control, здесь он просто ключ.
CREATE TABLE account (
    advertiser_id  integer     PRIMARY KEY CHECK (advertiser_id > 0),
    currency       char(3)     NOT NULL DEFAULT 'RUB',
    limit_micros   bigint      NOT NULL DEFAULT 0 CHECK (limit_micros >= 0),
    version        bigint      NOT NULL DEFAULT 1,
    updated_at     timestamptz NOT NULL DEFAULT now()
);

-- Двойная запись: сумма проводок каждой операции равна нулю.
CREATE TABLE billing_run (
    id             bigint      GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    day            date        NOT NULL,
    exchange_id    integer     NOT NULL,
    status         text        NOT NULL DEFAULT 'running' CHECK (status IN ('running', 'done', 'failed')),
    impressions    bigint      NOT NULL DEFAULT 0,
    cost_micros    bigint      NOT NULL DEFAULT 0,
    exchange_micros bigint,                                 -- сумма из отчёта биржи
    started_at     timestamptz NOT NULL DEFAULT now(),
    finished_at    timestamptz
);
CREATE UNIQUE INDEX billing_run_once ON billing_run (day, exchange_id) WHERE status = 'done';

CREATE TABLE ledger_tx (
    id              bigint      GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    kind            text        NOT NULL CHECK (kind IN ('topup', 'spend', 'correction')),
    billing_run_id  bigint      REFERENCES billing_run (id),
    created_at      timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE ledger_entry (
    tx_id          bigint  NOT NULL REFERENCES ledger_tx (id),
    account        text    NOT NULL,                        -- advertiser:12, exchange:1, revenue, bank
    amount_micros  bigint  NOT NULL CHECK (amount_micros <> 0),
    PRIMARY KEY (tx_id, account)
);

CREATE FUNCTION ledger_tx_balanced() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE s numeric;
BEGIN
    SELECT COALESCE(sum(amount_micros), 0) INTO s FROM ledger_entry WHERE tx_id = NEW.tx_id;
    IF s <> 0 THEN
        RAISE EXCEPTION 'операция % не сбалансирована: %', NEW.tx_id, s;
    END IF;
    RETURN NULL;
END $$;

CREATE CONSTRAINT TRIGGER ledger_entry_balanced
    AFTER INSERT OR UPDATE ON ledger_entry
    DEFERRABLE INITIALLY DEFERRED
    FOR EACH ROW EXECUTE FUNCTION ledger_tx_balanced();

-- Повтор запроса с тем же ключом возвращает прошлый результат и денег не добавляет.
CREATE TABLE topup (
    idempotency_key  text        PRIMARY KEY CHECK (idempotency_key <> ''),
    advertiser_id    integer     NOT NULL REFERENCES account (advertiser_id),
    amount_micros    bigint      NOT NULL CHECK (amount_micros > 0),
    tx_id            bigint      NOT NULL UNIQUE REFERENCES ledger_tx (id),
    created_at       timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE outbox (
    id            bigint      GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    topic         text        NOT NULL,
    key           bytea       NOT NULL,
    payload       bytea       NOT NULL,
    created_at    timestamptz NOT NULL DEFAULT now(),
    published_at  timestamptz
);
CREATE INDEX outbox_unpublished ON outbox (id) WHERE published_at IS NULL;
