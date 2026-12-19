package main

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"regexp"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/open-eda-labs/pay-spi-sim/internal/db"
)

// Pattern do EndToEndIdType do pacs.008.spi.1.16.xsd (contract/events/payment.updated/schema.yaml).
var endToEndID = regexp.MustCompile(`^E[0-9A-Z]{8}[0-9]{4}[0-1][0-9][0-3][0-9][0-2][0-9][0-5][0-9][a-zA-Z0-9]{11}$`)

// Intervalo da consulta ao banco durante o long-poll.
const pollEvery = 100 * time.Millisecond

// Tolerância da data do EndToEndId, para mais ou para menos (decisão 3 do Rafa).
const dateTolerance = 12 * time.Hour

// Leitores simultâneos por ISPB, como o limite da ICOM; o sétimo recebe 429.
const maxReaders = 6

// Uma ordem tem dois campos; o limite corta corpo gigante antes de ler.
const maxOrderBytes = 4 << 10

type sim struct {
	pool      *pgxpool.Pool
	lateDelay time.Duration // espera do ACSC atrasado
	pollWait  time.Duration // espera do long-poll antes do 204
	mu        sync.Mutex
	reading   map[string]int // leitores em andamento por ISPB
}

// enter conta mais um leitor do ISPB, se ainda cabe.
func (s *sim) enter(ispb string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.reading[ispb] >= maxReaders {
		return false
	}
	s.reading[ispb]++
	return true
}

func (s *sim) leave(ispb string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.reading[ispb]--
}

func (s *sim) readers(ispb string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.reading[ispb]
}

// pacs é a mensagem trocada com o PSP: JSON no lugar do XML assinado do Bacen.
type pacs struct {
	Type        string `json:"type"`
	EndToEndID  string `json:"end_to_end_id"`
	Status      string `json:"status,omitempty"`
	Reason      string `json:"reason,omitempty"`
	ReturnID    string `json:"return_id,omitempty"`
	AmountCents int64  `json:"amount_cents,omitempty"`
}

type order struct {
	EndToEndID  string `json:"end_to_end_id"`
	AmountCents int64  `json:"amount_cents"`
}

func (s *sim) routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /api/v1/in/{ispb}/msgs", s.receive)
	mux.HandleFunc("GET /api/v1/out/{ispb}/stream/{cursor}", s.pull)
	return mux
}

// outcome é a falha escolhida pelos centavos do valor, como cartão de teste (tabela no README).
type outcome struct {
	status, reason string
	delay          time.Duration
	fail5xx        bool
	refund         bool
}

func (s *sim) outcome(amount int64) outcome {
	switch amount % 100 {
	case 1:
		return outcome{status: "RJCT", reason: "AM04"}
	case 2:
		return outcome{} // silêncio
	case 3:
		return outcome{status: "ACSC", delay: s.lateDelay}
	case 4:
		return outcome{status: "ACSC", fail5xx: true}
	case 5:
		return outcome{status: "ACSC", refund: true}
	}
	return outcome{status: "ACSC"}
}

func (s *sim) receive(w http.ResponseWriter, r *http.Request) {
	ispb := r.PathValue("ispb")
	var o order
	r.Body = http.MaxBytesReader(w, r.Body, maxOrderBytes)
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(&o); err != nil || o.AmountCents <= 0 || !endToEndID.MatchString(o.EndToEndID) || o.EndToEndID[1:9] != ispb {
		http.Error(w, "ordem inválida", http.StatusBadRequest)
		return
	}
	code, err := s.store(r.Context(), ispb, o)
	if err != nil {
		slog.Error("envio falhou", "end_to_end_id", o.EndToEndID, "err", err)
		code = http.StatusServiceUnavailable // nada gravado: o PSP reenvia
	}
	w.WriteHeader(code)
}

// store grava a ordem nova, ou responde à repetida com a resposta guardada. Devolve o código HTTP.
func (s *sim) store(ctx context.Context, ispb string, o order) (code int, err error) {
	err = pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		q := db.New(tx)
		old, err := q.LockOrder(ctx, o.EndToEndID)
		switch {
		case errors.Is(err, pgx.ErrNoRows):
			code, err = s.create(ctx, q, ispb, o)
		case err == nil:
			code, err = s.resend(ctx, q, old, o)
		}
		return err
	})
	return code, err
}

func (s *sim) create(ctx context.Context, q *db.Queries, ispb string, o order) (int, error) {
	// Minuto contra minuto: a data do EndToEndId não tem segundos. Data impossível (mês 13) vira o ano 1.
	at, _ := time.Parse("200601021504", o.EndToEndID[9:21])
	if time.Now().Truncate(time.Minute).Sub(at).Abs() > dateTolerance {
		return http.StatusBadRequest, nil
	}
	out := s.outcome(o.AmountCents)
	answerAt := time.Now().Add(out.delay)
	params := db.InsertOrderParams{EndToEndID: o.EndToEndID, Ispb: ispb, AmountCents: o.AmountCents}
	if out.status != "" {
		params.Status, params.Reason, params.AnswerAt = &out.status, out.reason, &answerAt
	}
	if err := q.InsertOrder(ctx, params); err != nil {
		return 0, err
	}
	if err := answer(ctx, q, ispb, o, out, answerAt); err != nil {
		return 0, err
	}
	if out.fail5xx {
		return http.StatusInternalServerError, nil // gravou, mas o PSP não sabe: resultado desconhecido
	}
	return http.StatusCreated, nil
}

// answer grava as mensagens da resposta final e, no ACSC, o lançamento do extrato.
func answer(ctx context.Context, q *db.Queries, ispb string, o order, out outcome, at time.Time) error {
	if out.status == "" {
		return nil
	}
	msgs := []pacs{{Type: "pacs.002", EndToEndID: o.EndToEndID, Status: out.status, Reason: out.reason}}
	if out.refund {
		msgs = append(msgs, pacs{Type: "pacs.004", EndToEndID: o.EndToEndID, ReturnID: "D" + o.EndToEndID[1:], AmountCents: o.AmountCents})
	}
	for _, m := range msgs {
		if err := insertMessage(ctx, q, ispb, m, at); err != nil {
			return err
		}
	}
	if out.status != "ACSC" {
		return nil
	}
	return q.InsertStatement(ctx, db.InsertStatementParams{EndToEndID: o.EndToEndID, Ispb: ispb, AmountCents: o.AmountCents, SettledAt: at})
}

// resend responde ao reenvio com a resposta final guardada, nunca com outra.
func (s *sim) resend(ctx context.Context, q *db.Queries, old db.Order, o order) (int, error) {
	if old.AmountCents != o.AmountCents {
		slog.Error("alerta: reenvio em conflito com a ordem guardada", "alert", true, "end_to_end_id", o.EndToEndID)
		return http.StatusConflict, nil
	}
	if err := q.CountResend(ctx, o.EndToEndID); err != nil {
		return 0, err
	}
	// Resposta já visível: sai de novo, igual. Silêncio ou ACSC atrasado: nada novo.
	if old.Status != nil && !old.AnswerAt.After(time.Now()) {
		m := pacs{Type: "pacs.002", EndToEndID: o.EndToEndID, Status: *old.Status, Reason: old.Reason}
		if err := insertMessage(ctx, q, old.Ispb, m, time.Now()); err != nil {
			return 0, err
		}
	}
	return http.StatusCreated, nil
}

func insertMessage(ctx context.Context, q *db.Queries, ispb string, m pacs, visibleAt time.Time) error {
	body, err := json.Marshal(m)
	if err != nil {
		return err
	}
	return q.InsertMessage(ctx, db.InsertMessageParams{Ispb: ispb, Body: body, VisibleAt: visibleAt})
}

type pulled struct {
	ResourceID int64           `json:"resource_id"`
	Message    json.RawMessage `json:"message"`
}

// pull confirma o lote entregue com o cursor recebido e devolve até 10 mensagens não confirmadas.
// Sem mensagem, espera até pollWait e responde 204. Lote não confirmado volta na leitura seguinte.
func (s *sim) pull(w http.ResponseWriter, r *http.Request) {
	ispb, cursor := r.PathValue("ispb"), r.PathValue("cursor")
	acked, err := ackedPull(cursor)
	if err != nil {
		http.Error(w, "cursor inválido", http.StatusBadRequest)
		return
	}
	if !s.enter(ispb) {
		http.Error(w, "leitores demais", http.StatusTooManyRequests)
		return
	}
	defer s.leave(ispb)
	deadline := time.Now().Add(s.pollWait)
	for {
		pull, batch, err := s.take(r.Context(), ispb, acked)
		if err != nil {
			slog.Error("leitura falhou", "err", err)
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		if len(batch) > 0 {
			w.Header().Set("PI-Pull-Next", "/api/v1/out/"+ispb+"/stream/"+strconv.FormatInt(pull, 10))
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(batch)
			return
		}
		if time.Now().After(deadline) {
			w.Header().Set("PI-Pull-Next", "/api/v1/out/"+ispb+"/stream/"+cursor)
			w.WriteHeader(http.StatusNoContent)
			return
		}
		select {
		case <-r.Context().Done():
			return
		case <-time.After(pollEvery):
		}
	}
}

// ackedPull lê o cursor: o número da leitura confirmada; start é nenhuma.
func ackedPull(cursor string) (int64, error) {
	if cursor == "start" {
		return 0, nil
	}
	return strconv.ParseInt(cursor, 10, 64)
}

func (s *sim) take(ctx context.Context, ispb string, acked int64) (pull int64, batch []pulled, err error) {
	err = pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		q := db.New(tx)
		if err := q.AckPull(ctx, db.AckPullParams{Ispb: ispb, PullID: acked}); err != nil {
			return err
		}
		if pull, err = q.NextPull(ctx); err != nil {
			return err
		}
		rows, err := q.TakeBatch(ctx, db.TakeBatchParams{Ispb: ispb, PullID: pull})
		for _, row := range rows {
			batch = append(batch, pulled{ResourceID: row.ID, Message: row.Body})
		}
		return err
	})
	slices.SortFunc(batch, func(a, b pulled) int { return cmp.Compare(a.ResourceID, b.ResourceID) })
	return pull, batch, err
}
