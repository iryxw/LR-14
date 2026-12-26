package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func testConfig() Config {
	return Config{From: time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC), To: time.Date(2025, 12, 31, 0, 0, 0, 0, time.UTC), Currencies: []string{"JPY"}, Concurrency: 3, Capacity: 100, BatchSize: 100, FlushInterval: 2 * time.Second, HTTPTimeout: time.Second}
}

func xmlHistory(id, date, nominal, value string) string {
	return fmt.Sprintf(`<?xml version="1.0" encoding="windows-1251"?><ValCurs ID="%s"><Record Date="%s" Id="%s"><Nominal>%s</Nominal><Value>%s</Value></Record></ValCurs>`, id, date, id, nominal, value)
}

func TestFetch(t *testing.T) {
	for _, tt := range []struct {
		name, body string
		status     int
		bad        bool
	}{
		{"nominal preserved", xmlHistory("R01820", "10.01.2025", "100", "63,1234"), 200, false},
		{"invalid XML", "<", 200, true},
		{"HTTP error", "failure", 503, true},
		{"wrong ID", xmlHistory("wrong", "10.01.2025", "100", "63,1234"), 200, true},
		{"invalid date", xmlHistory("R01820", "invalid", "100", "63,1234"), 200, true},
		{"outside period", xmlHistory("R01820", "10.01.2024", "100", "63,1234"), 200, true},
		{"zero nominal", xmlHistory("R01820", "10.01.2025", "0", "63,1234"), 200, true},
		{"negative value", xmlHistory("R01820", "10.01.2025", "100", "-1,0000"), 200, true},
		{"zero value", xmlHistory("R01820", "10.01.2025", "100", "0,0000"), 200, true},
		{"empty history", `<ValCurs ID="R01820"/>`, 200, true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Query().Get("VAL_NM_RQ") != "R01820" || r.URL.Query().Get("date_req1") != "01/01/2025" || r.URL.Query().Get("date_req2") != "31/12/2025" {
					t.Error("wrong query")
				}
				w.WriteHeader(tt.status)
				fmt.Fprint(w, tt.body)
			}))
			defer s.Close()
			c := testConfig()
			c.BaseURL = s.URL
			rows, err := fetch(context.Background(), s.Client(), c, "JPY")
			if (err != nil) != tt.bad {
				t.Fatalf("rows=%v err=%v", rows, err)
			}
			if !tt.bad && (len(rows) != 1 || rows[0].Nominal != 100 || rows[0].Value != "63.1234" || rows[0].Date != "2025-01-10" || rows[0].Currency != "JPY" || rows[0].Source != "CBR") {
				t.Fatalf("unexpected rows: %+v", rows)
			}
		})
	}
}

func TestTLSVerification(t *testing.T) {
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, xmlHistory("R01820", "10.01.2025", "100", "63,1234"))
	}))
	defer server.Close()
	c := testConfig()
	c.BaseURL = server.URL
	// The default client must reject the test server's untrusted certificate.
	if _, err := fetch(context.Background(), &http.Client{Timeout: time.Second}, c, "JPY"); err == nil {
		t.Fatal("untrusted TLS certificate was accepted")
	}
}

type recordingWriter struct {
	bytes.Buffer
	writes int
}

func (w *recordingWriter) Write(b []byte) (int, error) { w.writes++; return w.Buffer.Write(b) }

type failingWriter struct{}

func (failingWriter) Write([]byte) (int, error) { return 0, errors.New("disk failure") }

type shortWriter struct{}

func (shortWriter) Write(b []byte) (int, error) { return len(b) - 1, nil }

func TestBatchSizeAndFinalFlush(t *testing.T) {
	input := make(chan Rate, 5)
	for i := 0; i < 5; i++ {
		input <- Rate{Currency: "JPY", Nominal: 100, Value: "63.1234"}
	}
	close(input)
	w := &recordingWriter{}
	count, err := writeBatches(w, input, 2, time.Hour)
	if err != nil || count != 5 || w.writes != 3 {
		t.Fatalf("count=%d writes=%d err=%v", count, w.writes, err)
	}
	lines := strings.Split(strings.TrimSpace(w.String()), "\n")
	if len(lines) != 5 {
		t.Fatal("wrong line count")
	}
	for _, line := range lines {
		var r Rate
		if json.Unmarshal([]byte(line), &r) != nil {
			t.Fatal("invalid JSON Lines")
		}
	}
}

func TestTimedFlush(t *testing.T) {
	input := make(chan Rate, 1)
	input <- Rate{Currency: "USD"}
	flushed := make(chan struct{}, 1)
	w := notifyWriter{flushed: flushed}
	done := make(chan error, 1)
	go func() { _, err := writeBatches(w, input, 100, 10*time.Millisecond); done <- err }()
	select {
	case <-flushed:
	case <-time.After(time.Second):
		close(input)
		t.Fatal("timer did not flush")
	}
	close(input)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

type notifyWriter struct{ flushed chan struct{} }

func (w notifyWriter) Write(b []byte) (int, error) { w.flushed <- struct{}{}; return len(b), nil }

func TestWriterErrorsDrainInput(t *testing.T) {
	for _, w := range []io.Writer{failingWriter{}, shortWriter{}} {
		input := make(chan Rate)
		done := make(chan error, 1)
		go func() { _, err := writeBatches(w, input, 1, time.Hour); done <- err }()
		go func() {
			for i := 0; i < 5; i++ {
				input <- Rate{}
			}
			close(input)
		}()
		select {
		case err := <-done:
			if err == nil {
				t.Fatal("expected write error")
			}
		case <-time.After(time.Second):
			t.Fatal("deadlock")
		}
	}
}

func TestParallelCollection(t *testing.T) {
	var active, maxActive atomic.Int32
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := active.Add(1)
		defer active.Add(-1)
		for {
			old := maxActive.Load()
			if n <= old || maxActive.CompareAndSwap(old, n) {
				break
			}
		}
		time.Sleep(30 * time.Millisecond)
		fmt.Fprint(w, xmlHistory(r.URL.Query().Get("VAL_NM_RQ"), "10.01.2025", "100", "63,1234"))
	}))
	defer s.Close()
	c := testConfig()
	c.BaseURL = s.URL
	c.Currencies = []string{"USD", "EUR", "CNY", "GBP", "JPY", "AMD"}
	out := make(chan Rate, 1)
	done := make(chan error, 1)
	go func() { done <- collect(context.Background(), s.Client(), c, out) }()
	count := 0
	for range out {
		count++
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if count != 6 || maxActive.Load() > 3 || maxActive.Load() < 2 {
		t.Fatalf("count=%d parallelism=%d", count, maxActive.Load())
	}
}

func TestCancellationDrainsCompletedResponse(t *testing.T) {
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, xmlHistory("R01820", "10.01.2025", "100", "63,1234"))
	}))
	defer s.Close()
	c := testConfig()
	c.BaseURL = s.URL
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	out := make(chan Rate)
	done := make(chan error, 1)
	go func() { done <- collect(ctx, s.Client(), c, out) }()
	select {
	case r := <-out:
		cancel()
		if r.Nominal != 100 {
			t.Fatal("lost record")
		}
	case <-time.After(time.Second):
		t.Fatal("no record")
	}
	for range out {
	}
	err := <-done
	if err != nil && !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

func TestCancellationAbortsRequest(t *testing.T) {
	started := make(chan struct{})
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { close(started); <-r.Context().Done() }))
	defer s.Close()
	c := testConfig()
	c.BaseURL = s.URL
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	out := make(chan Rate)
	done := make(chan error, 1)
	go func() { done <- collect(ctx, s.Client(), c, out) }()
	<-started
	cancel()
	for range out {
	}
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("expected cancellation: %v", err)
	}
}

func TestConfig(t *testing.T) {
	defaults := map[string]string{"CBR_BASE_URL": "https://www.cbr.ru/scripts/XML_dynamic.asp", "CURRENCIES": "USD,EUR,CNY,GBP,JPY,AMD", "DATE_FROM": "2025-01-01", "DATE_TO": "2025-12-31", "CONCURRENCY": "3", "CHANNEL_CAPACITY": "100", "BATCH_SIZE": "100", "FLUSH_INTERVAL": "2s", "HTTP_TIMEOUT": "30s", "OUTPUT_FILE": "data/raw/rates.jsonl"}
	for k, v := range defaults {
		t.Setenv(k, v)
	}
	c, err := loadConfig()
	if err != nil || c.Concurrency != 3 || len(c.Currencies) != 6 || c.BatchSize != 100 || c.FlushInterval != 2*time.Second {
		t.Fatalf("%+v %v", c, err)
	}
	for _, tt := range []struct{ k, v string }{{"CONCURRENCY", "0"}, {"CHANNEL_CAPACITY", "-1"}, {"BATCH_SIZE", "x"}, {"FLUSH_INTERVAL", "0s"}, {"HTTP_TIMEOUT", "bad"}, {"DATE_FROM", "bad"}, {"DATE_TO", "2024-01-01"}, {"CURRENCIES", "USD,USD"}, {"CURRENCIES", "BAD"}, {"OUTPUT_FILE", ""}, {"CBR_BASE_URL", "://bad"}} {
		t.Run(tt.k+tt.v, func(t *testing.T) {
			t.Setenv(tt.k, tt.v)
			if _, err := loadConfig(); err == nil {
				t.Fatal("expected config error")
			}
		})
	}
}
