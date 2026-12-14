-- +goose Up
-- Uma ordem por EndToEndId, guardada para sempre: idempotência sem janela, como no Bacen.
CREATE TABLE orders (
    end_to_end_id text PRIMARY KEY,
    ispb text NOT NULL,
    amount_cents bigint NOT NULL CHECK (amount_cents > 0),
    -- Resposta final, uma só por ordem. Nula enquanto o simulador fica em silêncio.
    status text CHECK (status IN ('ACSC', 'RJCT')),
    reason text NOT NULL DEFAULT '',
    -- Quando a resposta final fica visível na leitura (ACSC atrasado).
    answer_at timestamptz,
    received_count integer NOT NULL DEFAULT 1,
    created_at timestamptz NOT NULL DEFAULT now()
);

-- Mensagens para o PSP ler. Confirmadas pelo cursor seguinte, nunca por id > último.
CREATE TABLE messages (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    ispb text NOT NULL,
    body jsonb NOT NULL,
    visible_at timestamptz NOT NULL,
    pull_id bigint,
    acked boolean NOT NULL DEFAULT false
);

CREATE INDEX messages_unacked ON messages (ispb, id) WHERE NOT acked;

-- Cada resposta da leitura recebe um número novo: é o cursor do PI-Pull-Next.
CREATE SEQUENCE pull_seq;

-- Extrato do SPI simulado (regra 5): um lançamento por ordem liquidada.
CREATE TABLE statement (
    end_to_end_id text PRIMARY KEY REFERENCES orders,
    ispb text NOT NULL,
    amount_cents bigint NOT NULL CHECK (amount_cents > 0),
    settled_at timestamptz NOT NULL
);

-- +goose Down
DROP TABLE statement;
DROP SEQUENCE pull_seq;
DROP TABLE messages;
DROP TABLE orders;
