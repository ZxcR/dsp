-- Выключатель ставок (ТЗ 6.2, решение 017, 1): не больше одной строки. Пока строки нет, выключатель ни разу не трогали.
CREATE TABLE kill_switch (
    id          boolean     PRIMARY KEY DEFAULT true CHECK (id),
    engaged     boolean     NOT NULL,                   -- true: все ставки остановлены
    version     bigint      NOT NULL CHECK (version > 0),
    updated_at  timestamptz NOT NULL DEFAULT now()
);
