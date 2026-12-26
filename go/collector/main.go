package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
)

func run() error {
	c, err := loadConfig()
	if err != nil {
		return err
	}
	if err = os.MkdirAll(filepath.Dir(c.Output), 0755); err != nil {
		return err
	}
	f, err := os.Create(c.Output)
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	client := &http.Client{Timeout: c.HTTPTimeout}
	defer client.CloseIdleConnections()
	records := make(chan Rate, c.Capacity)
	done := make(chan error, 1)
	go func() { done <- collect(ctx, client, c, records) }()
	count, writeErr := writeBatches(f, records, c.BatchSize, c.FlushInterval)
	collectErr := <-done
	closeErr := f.Close()
	fmt.Fprintf(os.Stderr, "Записано: %d; файл: %s\n", count, c.Output)
	return errors.Join(collectErr, writeErr, closeErr)
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "Ошибка:", err)
		os.Exit(1)
	}
}
