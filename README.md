# pay-spi-sim

Simula o SPI (Sistema de Pagamentos Instantâneos) para o `pay-command-ms`, com dados sintéticos. Recebe a ordem (`pacs.008`) e devolve a resposta final (`pacs.002`) e a devolução (`pacs.004`) por leitura com long-poll e cursor, inspirada no Manual das Interfaces de Comunicação (ICOM) v1.12 do Bacen. Não se conecta ao SPI de verdade e não usa XML assinado: as mensagens são JSON.

Especificação: [pagamentos.md](https://github.com/open-eda-labs/pay-platform/blob/main/docs/pagamentos.md). Plano: [plano-nuvem.md](https://github.com/open-eda-labs/pay-platform/blob/main/docs/plano-nuvem.md), onda 1, tarefa 2.

## HTTP

| Rota | Faz |
|---|---|
| `POST /api/v1/in/{ispb}/msgs` | Envia a ordem: `{"end_to_end_id": "...", "amount_cents": 1500}`. `201` gravou; `400` ordem inválida ou corpo acima de 4 KiB, nada gravado; `409` mesmo `EndToEndId` com outro valor, nada muda e sai alerta no log; `500` só no valor de teste abaixo; `503` nada gravado, reenvie. |
| `GET /api/v1/out/{ispb}/stream/start` | Começa a leitura. |
| `GET /api/v1/out/{ispb}/stream/{cursor}` | Lê com o cursor do `PI-Pull-Next` anterior. Mais de 6 leituras simultâneas no mesmo ISPB: `429`. |

- **Leitura:** até 10 mensagens por resposta, num array JSON `[{"resource_id": 7, "message": {...}}]`. Sem mensagem, espera 5 s (long-poll) e responde `204`. Toda resposta `200` ou `204` traz `PI-Pull-Next`.
- **Confirmação pelo cursor:** ler com o cursor devolvido confirma tudo o que saiu até ele. O que não foi confirmado sai de novo, com o mesmo `resource_id`. A leitura escolhe o que está sem confirmação, nunca `id > último`. Feito para um leitor por ISPB: com dois, um confirma o lote do outro.
- **Mensagens:** `{"type": "pacs.002", "end_to_end_id": "...", "status": "ACSC" | "RJCT", "reason": "AM04"}` e `{"type": "pacs.004", "end_to_end_id": "...", "return_id": "D...", "amount_cents": 1500}`.
- **`EndToEndId`:** pattern do `pacs.008.spi.1.16.xsd` (cópia em `contract/events/payment.updated/schema.yaml`), com o ISPB igual ao da rota. Ordem nova com a data do id fora de 12 h, para mais ou para menos, do horário de processamento: `400` (decisão 3 do Rafa).
- **Uma resposta final por `EndToEndId`, guardada para sempre** (idempotência sem janela). O reenvio de uma ordem com resposta já visível recebe de novo a mesma resposta; nunca outra. Reenvio de ordem em silêncio ou com ACSC atrasado não gera nada novo.

## Falha escolhida pelo valor

Os dois últimos dígitos dos centavos escolhem o comportamento, como cartão de teste.

| Centavos terminados em | Exemplo | Resposta |
|---|---|---|
| `01` | R$ 15,01 | `RJCT` com motivo `AM04` (saldo insuficiente) |
| `02` | R$ 15,02 | Silêncio: grava a ordem e nunca responde |
| `03` | R$ 15,03 | `ACSC` atrasado: fica visível 30 s depois do envio |
| `04` | R$ 15,04 | Grava e liquida, mas o envio responde `500` (resultado desconhecido para quem envia) |
| `05` | R$ 15,05 | `ACSC` e, em seguida, `pacs.004` devolvendo o valor inteiro |
| qualquer outro | R$ 15,00 | `ACSC` |

## Extrato (regra 5)

Cada `ACSC` grava uma linha em `spi_sim.statement` (`end_to_end_id`, `ispb`, `amount_cents`, `settled_at`), na mesma transação da resposta. O `pay-recon-job` lê essa tabela para conferir que todo pagamento liquidado existe nos três lados.

## Rodar

| Variável | Uso |
|---|---|
| `DATABASE_URL` | URI do libpq, com o papel `pay_spi_sim` (esquema `spi_sim`, `db/roles.sql` do `pay-platform`) |

Escuta em `:8080`. Ao subir, aplica as migrações (goose, embutidas no binário); com o banco fora do ar, não abre a porta e tenta de novo a cada segundo.

```bash
go test -race ./...     # sem DATABASE_URL, sobe postgres:18.7 com Testcontainers
go generate ./...       # sqlc, a partir de db/query.sql e das migrações
```
