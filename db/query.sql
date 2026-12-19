-- name: LockOrder :one
SELECT * FROM orders WHERE end_to_end_id = $1 FOR UPDATE;

-- Envio simultâneo do mesmo id: a chave primária recusa o segundo, que recebe 503 e reenvia.
-- name: InsertOrder :exec
INSERT INTO orders (end_to_end_id, ispb, amount_cents, status, reason, answer_at)
VALUES ($1, $2, $3, $4, $5, $6);

-- name: CountResend :exec
UPDATE orders SET received_count = received_count + 1 WHERE end_to_end_id = $1;

-- name: InsertMessage :exec
INSERT INTO messages (ispb, body, visible_at) VALUES ($1, $2, $3);

-- name: InsertStatement :exec
INSERT INTO statement (end_to_end_id, ispb, amount_cents, settled_at) VALUES ($1, $2, $3, $4);

-- Confirma tudo o que saiu até o cursor: o PSP já gravou esses lotes.
-- shortcut: confirma tudo até o cursor, inclusive lote entregue a outro leitor; vale porque o pay-command-ms tem um leitor só por ISPB. Confirmar por leitor quando houver mais de uma réplica.
-- name: AckPull :exec
UPDATE messages SET acked = true WHERE ispb = sqlc.arg(ispb) AND NOT acked AND pull_id <= sqlc.arg(pull_id)::bigint;

-- name: NextPull :one
SELECT nextval('pull_seq')::bigint;

-- Lote repetido guarda o primeiro pull_id: o cursor daquela entrega ainda o confirma.
-- name: TakeBatch :many
WITH batch AS (
    SELECT msg.id FROM messages msg
    WHERE msg.ispb = sqlc.arg(ispb) AND NOT msg.acked AND msg.visible_at <= now()
    ORDER BY msg.id
    LIMIT 10
    FOR UPDATE SKIP LOCKED
)
UPDATE messages m SET pull_id = coalesce(m.pull_id, sqlc.arg(pull_id)::bigint) FROM batch WHERE m.id = batch.id
RETURNING m.id, m.body;
