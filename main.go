// pay-spi-sim simula o SPI para o pay-command-ms: recebe a ordem (pacs.008) e entrega as
// respostas (pacs.002 e pacs.004) por leitura com long-poll e cursor, como a ICOM do Bacen.
package main

//go:generate go run github.com/sqlc-dev/sqlc/cmd/sqlc@v1.30.0 generate

import (
	"context"
	"errors"
	"io/fs"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/pressly/goose/v3"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"golang.org/x/sync/errgroup"

	"github.com/open-eda-labs/pay-spi-sim/internal/db"
)

func migrate(ctx context.Context, pool *pgxpool.Pool) error {
	sqlDB := stdlib.OpenDBFromPool(pool)
	defer func() { _ = sqlDB.Close() }()
	dir, err := fs.Sub(db.Migrations, "migrations")
	if err != nil {
		return err
	}
	p, err := goose.NewProvider(goose.DialectPostgres, sqlDB, dir)
	if err != nil {
		return err
	}
	_, err = p.Up(ctx)
	return err
}

// Prazos: o padrão do net/http é sem prazo nenhum.
const (
	lateDelay         = 30 * time.Second          // ACSC atrasado: chega depois do reenvio do PSP
	pollWait          = 5 * time.Second           // long-poll: "alguns segundos" na ICOM
	readHeaderTimeout = 5 * time.Second           // cliente lento não segura conexão antes do corpo
	readTimeout       = 10 * time.Second          // a ordem tem até 4 KiB
	writeTimeout      = pollWait + 10*time.Second // cobre o long-poll inteiro
	idleTimeout       = 60 * time.Second          // sem ele, herda o ReadTimeout
	shutdownTimeout   = 10 * time.Second          // espera o long-poll em curso, 5 s, com folga
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, ":8080"); err != nil {
		slog.Error("pay-spi-sim parou", "err", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, addr string) error {
	cfg, err := pgxpool.ParseConfig(os.Getenv("DATABASE_URL"))
	if err != nil {
		return err
	}
	cfg.MaxConns = 8 // cada leitura em long-poll usa uma conexão por vez; 6 leitores e o envio cabem
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return err
	}
	defer pool.Close()
	// Banco fora do ar ao subir: não escuta a porta (não fica pronto) e tenta de novo.
	for err = migrate(ctx, pool); err != nil; err = migrate(ctx, pool) {
		slog.Warn("migração falhou; nova tentativa em 1 s", "err", err)
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(time.Second):
		}
	}
	// shortcut: spans sem exportador; o OTLP entra com o deploy da onda 2.
	otel.SetTracerProvider(sdktrace.NewTracerProvider())
	otel.SetTextMapPropagator(propagation.TraceContext{})
	s := &sim{pool: pool, lateDelay: lateDelay, pollWait: pollWait, reading: map[string]int{}}
	srv := &http.Server{
		Addr:              addr,
		Handler:           otelhttp.NewHandler(s.routes(), "pay-spi-sim"),
		BaseContext:       func(net.Listener) context.Context { return ctx }, // desligar encerra o long-poll
		ReadHeaderTimeout: readHeaderTimeout,
		ReadTimeout:       readTimeout,
		WriteTimeout:      writeTimeout,
		IdleTimeout:       idleTimeout,
	}
	g, gctx := errgroup.WithContext(ctx)
	g.Go(srv.ListenAndServe)
	g.Go(func() error {
		<-gctx.Done()
		shutdown, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
		defer cancel()
		return srv.Shutdown(shutdown)
	})
	if err := g.Wait(); !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}
