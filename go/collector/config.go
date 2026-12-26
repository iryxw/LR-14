package main

import (
	"fmt"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"
)

var currencyIDs = map[string]string{"USD": "R01235", "EUR": "R01239", "CNY": "R01375", "GBP": "R01035", "JPY": "R01820", "AMD": "R01060"}

type Config struct {
	BaseURL, Output                  string
	Currencies                       []string
	From, To                         time.Time
	Concurrency, Capacity, BatchSize int
	FlushInterval, HTTPTimeout       time.Duration
}

func loadConfig() (Config, error) {
	get := func(k, fallback string) string {
		if v, ok := os.LookupEnv(k); ok {
			return v
		}
		return fallback
	}
	c := Config{BaseURL: get("CBR_BASE_URL", "https://www.cbr.ru/scripts/XML_dynamic.asp"), Output: get("OUTPUT_FILE", "data/raw/rates.jsonl")}
	var err error
	c.From, err = time.Parse(time.DateOnly, get("DATE_FROM", "2025-01-01"))
	if err != nil {
		return c, fmt.Errorf("DATE_FROM: %w", err)
	}
	c.To, err = time.Parse(time.DateOnly, get("DATE_TO", "2025-12-31"))
	if err != nil {
		return c, fmt.Errorf("DATE_TO: %w", err)
	}
	if c.To.Before(c.From) {
		return c, fmt.Errorf("DATE_TO precedes DATE_FROM")
	}
	u, err := url.Parse(c.BaseURL)
	if err != nil || u.Host == "" || (u.Scheme != "https" && u.Scheme != "http") {
		return c, fmt.Errorf("invalid CBR_BASE_URL")
	}
	if c.Output == "" {
		return c, fmt.Errorf("empty OUTPUT_FILE")
	}
	seen := map[string]bool{}
	for _, s := range strings.Split(get("CURRENCIES", "USD,EUR,CNY,GBP,JPY,AMD"), ",") {
		s = strings.TrimSpace(s)
		if currencyIDs[s] == "" || seen[s] {
			return c, fmt.Errorf("unsupported or duplicate currency %q", s)
		}
		seen[s] = true
		c.Currencies = append(c.Currencies, s)
	}
	for _, item := range []struct {
		k, def string
		p      *int
	}{{"CONCURRENCY", "3", &c.Concurrency}, {"CHANNEL_CAPACITY", "100", &c.Capacity}, {"BATCH_SIZE", "100", &c.BatchSize}} {
		*item.p, err = strconv.Atoi(get(item.k, item.def))
		if err != nil || *item.p <= 0 {
			return c, fmt.Errorf("%s must be a positive integer", item.k)
		}
	}
	for _, item := range []struct {
		k, def string
		p      *time.Duration
	}{{"FLUSH_INTERVAL", "2s", &c.FlushInterval}, {"HTTP_TIMEOUT", "30s", &c.HTTPTimeout}} {
		*item.p, err = time.ParseDuration(get(item.k, item.def))
		if err != nil || *item.p <= 0 {
			return c, fmt.Errorf("%s must be a positive duration", item.k)
		}
	}
	return c, nil
}
