package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"log"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
)

var databaseURL = os.Getenv("DATABASE_URL")

// Sem DATABASE_URL, sobe o PostgreSQL do compose e cria o papel e o esquema do serviço
// como o db/roles.sql do pay-platform.
func TestMain(m *testing.M) {
	if databaseURL == "" {
		ctx := context.Background()
		c, err := postgres.Run(ctx, "postgres:18.7@sha256:64c8b0d31e4ab6ea665e8426ea406a94bf52de3c05b3a4a8bf713704eefa9328", // a mesma do compose do pay-platform
			testcontainers.WithEnv(map[string]string{"POSTGRES_HOST_AUTH_METHOD": "trust"}),
			postgres.BasicWaitStrategies())
		if err != nil {
			log.Fatal(err)
		}
		admin, err := c.ConnectionString(ctx)
		if err != nil {
			log.Fatal(err)
		}
		pool, err := pgxpool.New(ctx, admin)
		if err != nil {
			log.Fatal(err)
		}
		if _, err := pool.Exec(ctx, `CREATE ROLE pay_spi_sim LOGIN;
			CREATE SCHEMA spi_sim AUTHORIZATION pay_spi_sim;
			ALTER ROLE pay_spi_sim SET search_path = spi_sim`); err != nil {
			log.Fatal(err)
		}
		pool.Close()
		databaseURL = strings.Replace(admin, "postgres:postgres@", "pay_spi_sim@", 1)
		code := m.Run()
		_ = c.Terminate(ctx)
		os.Exit(code)
	}
	os.Exit(m.Run())
}

type harness struct {
	t    *testing.T
	pool *pgxpool.Pool
	sim  *sim
	srv  *httptest.Server
	ispb string
}

func newHarness(t *testing.T) *harness {
	t.Helper()
	pool, err := pgxpool.New(t.Context(), databaseURL)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	if err := migrate(t.Context(), pool); err != nil {
		t.Fatal(err)
	}
	// O ACSC atrasado não fica visível sozinho no teste: arrive() adianta o relógio dele.
	s := &sim{pool: pool, lateDelay: time.Hour, pollWait: 300 * time.Millisecond, reading: map[string]int{}}
	srv := httptest.NewServer(s.routes())
	t.Cleanup(srv.Close)
	// Um ISPB por teste: as filas de leitura não se misturam.
	return &harness{t: t, pool: pool, sim: s, srv: srv, ispb: strings.ToUpper(rand.Text()[:8])}
}

// arrive faz o atraso das respostas agendadas passar: elas ficam visíveis já.
func (h *harness) arrive() {
	h.t.Helper()
	if _, err := h.pool.Exec(h.t.Context(), "UPDATE messages SET visible_at = now() WHERE ispb = $1 AND visible_at > now()", h.ispb); err != nil {
		h.t.Fatal(err)
	}
}

func (h *harness) e2e(at time.Time) string {
	return "E" + h.ispb + at.UTC().Format("200601021504") + rand.Text()[:11]
}

func (h *harness) send(e2e string, amount int64) int {
	h.t.Helper()
	return h.sendRaw(fmt.Sprintf(`{"end_to_end_id":%q,"amount_cents":%d}`, e2e, amount))
}

func (h *harness) sendRaw(body string) int {
	h.t.Helper()
	resp, err := http.Post(h.srv.URL+"/api/v1/in/"+h.ispb+"/msgs", "application/json", strings.NewReader(body))
	if err != nil {
		h.t.Fatal(err)
	}
	_ = resp.Body.Close()
	return resp.StatusCode
}

type pulledMsg struct {
	ResourceID int64 `json:"resource_id"`
	Message    pacs  `json:"message"`
}

// pull lê um lote no caminho dado e devolve o código, o PI-Pull-Next e as mensagens.
func (h *harness) pull(path string) (int, string, []pulledMsg) {
	h.t.Helper()
	resp, err := http.Get(h.srv.URL + path)
	if err != nil {
		h.t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	var msgs []pulledMsg
	if resp.StatusCode == http.StatusOK {
		if err := json.NewDecoder(resp.Body).Decode(&msgs); err != nil {
			h.t.Fatal(err)
		}
	}
	return resp.StatusCode, resp.Header.Get("PI-Pull-Next"), msgs
}

func (h *harness) start() string { return "/api/v1/out/" + h.ispb + "/stream/start" }

func (h *harness) settled(e2e string) bool {
	h.t.Helper()
	var n int
	if err := h.pool.QueryRow(h.t.Context(), "SELECT count(*) FROM statement WHERE end_to_end_id = $1", e2e).Scan(&n); err != nil {
		h.t.Fatal(err)
	}
	return n == 1
}

func TestFailureChosenByAmount(t *testing.T) {
	cases := []struct {
		cents     int64
		code      int
		messages  []pacs
		late      bool
		statement bool
	}{
		{10000, 201, []pacs{{Type: "pacs.002", Status: "ACSC"}}, false, true},
		{10001, 201, []pacs{{Type: "pacs.002", Status: "RJCT", Reason: "AM04"}}, false, false},
		{10002, 201, nil, false, false},
		{10003, 201, []pacs{{Type: "pacs.002", Status: "ACSC"}}, true, true},
		{10004, 500, []pacs{{Type: "pacs.002", Status: "ACSC"}}, false, true},
		{10005, 201, []pacs{{Type: "pacs.002", Status: "ACSC"}, {Type: "pacs.004", AmountCents: 10005}}, false, true},
	}
	for _, c := range cases {
		t.Run(fmt.Sprint(c.cents), func(t *testing.T) {
			h := newHarness(t)
			e2e := h.e2e(time.Now())
			if code := h.send(e2e, c.cents); code != c.code {
				t.Fatalf("envio: código %d, esperado %d", code, c.code)
			}
			if h.settled(e2e) != c.statement {
				t.Fatalf("extrato: %v, esperado %v", !c.statement, c.statement)
			}
			code, next, got := h.pull(h.start())
			if c.late || c.messages == nil {
				if code != http.StatusNoContent || next == "" {
					t.Fatalf("antes da hora: código %d, next %q", code, next)
				}
			}
			if c.late {
				h.arrive()
				code, _, got = h.pull(next)
			}
			if c.messages == nil {
				return
			}
			if code != http.StatusOK || len(got) != len(c.messages) {
				t.Fatalf("leitura: código %d, mensagens %+v", code, got)
			}
			for i, want := range c.messages {
				want.EndToEndID = e2e
				if want.Type == "pacs.004" {
					want.ReturnID = "D" + e2e[1:]
				}
				if got[i].Message != want {
					t.Fatalf("mensagem %d: %+v, esperada %+v", i, got[i].Message, want)
				}
			}
		})
	}
}

func TestOneFinalAnswerPerEndToEndId(t *testing.T) {
	h := newHarness(t)
	e2e := h.e2e(time.Now())
	if code := h.send(e2e, 501); code != 201 {
		t.Fatalf("envio: %d", code)
	}
	_, next, first := h.pull(h.start())
	if code := h.send(e2e, 501); code != 201 {
		t.Fatalf("reenvio: %d", code)
	}
	_, _, again := h.pull(next)
	if len(first) != 1 || len(again) != 1 || first[0].Message != again[0].Message || first[0].Message.Status != "RJCT" {
		t.Fatalf("respostas: %+v e %+v", first, again)
	}
	// Mesmo EndToEndId com outro valor: conflito e alerta, sem resposta nova.
	var logs bytes.Buffer
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))
	defer slog.SetDefault(slog.New(slog.NewTextHandler(os.Stderr, nil)))
	if code := h.send(e2e, 500); code != http.StatusConflict || !strings.Contains(logs.String(), "alert=true") {
		t.Fatalf("conflito: %d, log %q", code, logs.String())
	}
	var amount int64
	var count int32
	if err := h.pool.QueryRow(t.Context(), "SELECT amount_cents, received_count FROM orders WHERE end_to_end_id = $1", e2e).Scan(&amount, &count); err != nil {
		t.Fatal(err)
	}
	if amount != 501 || count != 2 || h.settled(e2e) {
		t.Fatalf("ordem: valor %d, recebida %d vezes", amount, count)
	}
}

func TestResendBeforeAnswerAddsNothing(t *testing.T) {
	h := newHarness(t)
	silent, late := h.e2e(time.Now()), h.e2e(time.Now())
	for range 2 {
		if h.send(silent, 102) != 201 || h.send(late, 103) != 201 {
			t.Fatal("envio recusado")
		}
	}
	if code, _, got := h.pull(h.start()); code != http.StatusNoContent {
		t.Fatalf("antes da resposta: %d %+v", code, got)
	}
	h.arrive()
	if _, _, got := h.pull(h.start()); len(got) != 1 || got[0].Message.EndToEndID != late {
		t.Fatalf("depois do atraso: %+v", got)
	}
}

func TestEndToEndIdOutside12hIsRefused(t *testing.T) {
	h := newHarness(t)
	// Longe da virada do minuto: o teste e o simulador leem o mesmo minuto.
	if time.Now().Second() > 55 {
		time.Sleep(6 * time.Second)
	}
	now := time.Now().Truncate(time.Minute)
	for _, at := range []time.Time{now.Add(-12*time.Hour - time.Minute), now.Add(12*time.Hour + time.Minute)} {
		e2e := h.e2e(at)
		if code := h.send(e2e, 100); code != http.StatusBadRequest {
			t.Fatalf("%s: código %d", e2e, code)
		}
	}
	for _, at := range []time.Time{now.Add(-12 * time.Hour), now.Add(12 * time.Hour)} {
		if code := h.send(h.e2e(at), 100); code != 201 {
			t.Fatalf("no limite de 12 h: código %d", code)
		}
	}
	var n int
	if err := h.pool.QueryRow(t.Context(), "SELECT count(*) FROM orders WHERE ispb = $1", h.ispb).Scan(&n); err != nil {
		t.Fatal(err)
	}
	if n != 2 {
		t.Fatalf("ordens gravadas: %d", n)
	}
}

func TestMalformedOrderIs400(t *testing.T) {
	h := newHarness(t)
	e2e := h.e2e(time.Now())
	other := "E" + "ZZZZZZZZ" + e2e[9:]
	for _, body := range []string{
		fmt.Sprintf(`{"end_to_end_id":%q,"amount_cents":0}`, e2e),
		fmt.Sprintf(`{"end_to_end_id":%q,"amount_cents":-1}`, e2e),
		fmt.Sprintf(`{"end_to_end_id":%q,"amount_cents":9223372036854775808}`, e2e),
		fmt.Sprintf(`{"end_to_end_id":%q,"amount_cents":1,"extra":1}`, e2e),
		fmt.Sprintf(`{"end_to_end_id":%q,"amount_cents":1}`, e2e[:31]),
		fmt.Sprintf(`{"end_to_end_id":%q,"amount_cents":1}`, other),
		`{"end_to_end_id":"E` + h.ispb + `202613320000abcdefghijk","amount_cents":1}`,
		`[]`,
	} {
		if code := h.sendRaw(body); code != http.StatusBadRequest {
			t.Fatalf("%s: código %d", body, code)
		}
	}
}

func TestIdempotencyHasNoWindow(t *testing.T) {
	h := newHarness(t)
	// Ordem recebida há 30 dias: a data do EndToEndId já não passaria na janela de 12 h.
	e2e := h.e2e(time.Now().AddDate(0, 0, -30))
	if _, err := h.pool.Exec(t.Context(), `INSERT INTO orders (end_to_end_id, ispb, amount_cents, status, answer_at, created_at)
		VALUES ($1, $2, 700, 'ACSC', now() - interval '30 days', now() - interval '30 days')`, e2e, h.ispb); err != nil {
		t.Fatal(err)
	}
	if code := h.send(e2e, 700); code != 201 {
		t.Fatalf("reenvio: %d", code)
	}
	_, _, got := h.pull(h.start())
	if len(got) != 1 || got[0].Message.Status != "ACSC" {
		t.Fatalf("resposta guardada: %+v", got)
	}
}

func TestPullReturnsTenAndRedeliversUntilCursorMoves(t *testing.T) {
	h := newHarness(t)
	for range 12 {
		if code := h.send(h.e2e(time.Now()), 100); code != 201 {
			t.Fatalf("envio: %d", code)
		}
	}
	// A primeira leitura recebe o número 1: start não pode confirmar nenhuma leitura, nem a 1.
	if _, err := h.pool.Exec(t.Context(), "SELECT setval('pull_seq', 1, false)"); err != nil {
		t.Fatal(err)
	}
	_, next, first := h.pull(h.start())
	// Sem seguir o cursor, o lote volta: a leitura nunca perde mensagem.
	_, _, again := h.pull(h.start())
	if len(first) != 10 || len(again) != 10 || first[0].ResourceID != again[0].ResourceID {
		t.Fatalf("lotes: %d e %d", len(first), len(again))
	}
	_, next, rest := h.pull(next)
	if len(rest) != 2 {
		t.Fatalf("resto: %d", len(rest))
	}
	code, last, none := h.pull(next)
	if code != http.StatusNoContent || last == "" || none != nil {
		t.Fatalf("fim: código %d, next %q", code, last)
	}
	if code, _, _ := h.pull("/api/v1/out/" + h.ispb + "/stream/abc"); code != http.StatusBadRequest {
		t.Fatalf("cursor inválido: %d", code)
	}
}

func TestRunServesUntilCanceled(t *testing.T) {
	t.Setenv("DATABASE_URL", databaseURL)
	ctx, cancel := context.WithCancel(t.Context())
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := lis.Addr().String()
	_ = lis.Close()
	done := make(chan error)
	go func() { done <- run(ctx, addr) }()
	h := &harness{t: t, srv: &httptest.Server{URL: "http://" + addr}, ispb: strings.ToUpper(rand.Text()[:8])}
	deadline := time.Now().Add(10 * time.Second)
	for code := 0; code != http.StatusCreated; {
		if time.Now().After(deadline) {
			t.Fatal("serviço não respondeu")
		}
		time.Sleep(50 * time.Millisecond)
		if resp, err := http.Post(h.srv.URL+"/api/v1/in/"+h.ispb+"/msgs", "application/json",
			strings.NewReader(fmt.Sprintf(`{"end_to_end_id":%q,"amount_cents":1}`, h.e2e(time.Now())))); err == nil {
			code = resp.StatusCode
			_ = resp.Body.Close()
		}
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func TestOversizedOrderIs400(t *testing.T) {
	h := newHarness(t)
	// Ordem válida com 1 MiB de espaço: só o limite do corpo a recusa.
	body := "{" + strings.Repeat(" ", 1<<20) + fmt.Sprintf(`"end_to_end_id":%q,"amount_cents":100}`, h.e2e(time.Now()))
	if code := h.sendRaw(body); code != http.StatusBadRequest {
		t.Fatalf("código %d", code)
	}
}

func TestSeventhReaderIs429(t *testing.T) {
	h := newHarness(t)
	h.sim.pollWait = time.Minute // os 6 leitores ficam no long-poll até o fim do teste
	ctx, cancel := context.WithCancel(t.Context())
	var wg sync.WaitGroup
	defer wg.Wait()
	defer cancel()
	for range maxReaders {
		wg.Add(1)
		go func() {
			defer wg.Done()
			req, _ := http.NewRequestWithContext(ctx, http.MethodGet, h.srv.URL+h.start(), nil)
			if resp, err := http.DefaultClient.Do(req); err == nil {
				_ = resp.Body.Close()
			}
		}()
	}
	deadline := time.Now().Add(10 * time.Second)
	for h.sim.readers(h.ispb) < maxReaders {
		if time.Now().After(deadline) {
			t.Fatal("os 6 leitores não chegaram")
		}
		time.Sleep(10 * time.Millisecond)
	}
	if code, _, _ := h.pull(h.start()); code != http.StatusTooManyRequests {
		t.Fatalf("sétimo leitor: %d", code)
	}
}
