package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/rislanov/vllm-priority-gateway/internal/config"
	pgstore "github.com/rislanov/vllm-priority-gateway/internal/store/postgres"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	if err := runCommand(ctx, os.Args[1:], os.LookupEnv, os.Stdout, os.Stderr); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func runCommand(ctx context.Context, args []string, getenv config.LookupFunc, stdout, stderr io.Writer) error {
	switch {
	case len(args) == 0:
		return run(ctx, getenv, nil, stdout, stderr, false)
	case len(args) == 1 && args[0] == "healthcheck":
		healthCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		address, _ := getenv("LLMGW_LISTEN_ADDRESS")
		endpoint, err := gatewayHealthEndpoint(address)
		if err != nil {
			return err
		}
		return checkGatewayHealth(healthCtx, endpoint)
	case len(args) == 1 && args[0] == "migrate":
		url, err := config.LoadMigrationURL(getenv)
		if err != nil {
			return err
		}
		started := time.Now()
		fmt.Fprintf(stderr, "starting PostgreSQL migrations target=%d\n", pgstore.SchemaVersion)
		if err := pgstore.Migrate(ctx, url); err != nil {
			return fmt.Errorf("PostgreSQL migration failed after %s: %w", time.Since(started), err)
		}
		fmt.Fprintf(stdout, "PostgreSQL migrations complete version=%d dirty=false elapsed=%s\n", pgstore.SchemaVersion, time.Since(started))
		return nil
	case len(args) == 2 && args[0] == "serve" && args[1] == "--schema=verify":
		return run(ctx, getenv, nil, stdout, stderr, true)
	default:
		return errors.New("usage: gateway [healthcheck | migrate | serve --schema=verify]")
	}
}

func gatewayHealthEndpoint(address string) (string, error) {
	if address == "" {
		address = ":8080"
	}
	host, port, err := net.SplitHostPort(address)
	if err != nil {
		return "", fmt.Errorf("parse gateway healthcheck listen address: %w", err)
	}
	if host == "" {
		host = "127.0.0.1"
	} else if ip := net.ParseIP(host); ip != nil && ip.IsUnspecified() {
		// net.Listen("tcp", "[::]:port") also accepts IPv4, including its
		// fallback when the container has IPv6 disabled.
		host = "127.0.0.1"
	}
	return (&url.URL{Scheme: "http", Host: net.JoinHostPort(host, port), Path: "/healthz"}).String(), nil
}

func checkGatewayHealth(ctx context.Context, endpoint string) error {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return fmt.Errorf("create gateway healthcheck request: %w", err)
	}
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		return fmt.Errorf("request gateway health: %w", err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return fmt.Errorf("gateway healthcheck returned HTTP %d", response.StatusCode)
	}
	return nil
}

func run(ctx context.Context, getenv config.LookupFunc, listener net.Listener, stdout, stderr io.Writer, verifySchema bool) error {
	cfg, err := config.Load(getenv)
	if err != nil {
		return fmt.Errorf("load configuration: %w", err)
	}
	if verifySchema {
		if cfg.DatabaseDriver != "postgres" {
			return errors.New("serve --schema=verify requires LLMGW_DATABASE_DRIVER=postgres")
		}
		if raw, _ := getenv("LLMGW_DATABASE_MIGRATION_URL"); raw != "" {
			return errors.New("remove LLMGW_DATABASE_MIGRATION_URL from serve --schema=verify")
		}
		cfg.VerifySchema = true
	}
	application, err := newGatewayApplication(ctx, cfg, getenv, stderr)
	if err != nil {
		return err
	}
	shutdown := newShutdownBudget(cfg.ShutdownGracePeriod)
	return runGatewayLifecycle(shutdown, application.Close, func(shutdown *shutdownBudget) error {
		if listener == nil {
			listener, err = net.Listen("tcp", cfg.ListenAddress)
			if err != nil {
				return fmt.Errorf("listen on %s: %w", cfg.ListenAddress, err)
			}
		}
		return serveGateway(ctx, listener, application.Handler(), shutdown, stdout)
	})
}

func runGatewayLifecycle(
	shutdown *shutdownBudget,
	closeApplication func(context.Context) error,
	serve func(*shutdownBudget) error,
) (runErr error) {
	defer shutdown.Cancel()
	defer func() {
		if err := closeApplication(shutdown.Context()); err != nil {
			runErr = errors.Join(runErr, fmt.Errorf("drain usage recorder: %w", err))
		}
	}()
	return serve(shutdown)
}

func writeJSON(writer http.ResponseWriter, status int, value any) {
	writer.Header().Set("Content-Type", "application/json; charset=utf-8")
	writer.WriteHeader(status)
	_ = json.NewEncoder(writer).Encode(value)
}
