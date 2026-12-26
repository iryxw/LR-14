package main

import (
	"context"
	"encoding/json"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"
)

type Rate struct {
	Date       string `json:"date"`
	CurrencyID string `json:"currency_id"`
	Currency   string `json:"currency"`
	Nominal    int    `json:"nominal"`
	Value      string `json:"value"`
	Source     string `json:"source"`
}

var decimalPattern = regexp.MustCompile(`^[0-9]+\.[0-9]+$`)

func fetch(ctx context.Context, client *http.Client, c Config, currency string) ([]Rate, error) {
	u, err := url.Parse(c.BaseURL)
	if err != nil {
		return nil, err
	}
	q := u.Query()
	q.Set("date_req1", c.From.Format("02/01/2006"))
	q.Set("date_req2", c.To.Format("02/01/2006"))
	q.Set("VAL_NM_RQ", currencyIDs[currency])
	u.RawQuery = q.Encode()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return nil, err
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("HTTP %d", resp.StatusCode)
	}
	var payload struct {
		XMLName xml.Name `xml:"ValCurs"`
		ID      string   `xml:"ID,attr"`
		Records []struct {
			Date    string `xml:"Date,attr"`
			ID      string `xml:"Id,attr"`
			Nominal string `xml:"Nominal"`
			Value   string `xml:"Value"`
		} `xml:"Record"`
	}
	dec := xml.NewDecoder(io.LimitReader(resp.Body, 10<<20))
	// The dynamic endpoint contains only ASCII field values, even when its
	// declaration specifies Windows-1251. Reject non-ASCII rather than corrupt it.
	dec.CharsetReader = func(charset string, r io.Reader) (io.Reader, error) {
		if !strings.EqualFold(charset, "windows-1251") {
			return nil, fmt.Errorf("unsupported XML charset %s", charset)
		}
		b, e := io.ReadAll(r)
		if e != nil {
			return nil, e
		}
		for _, v := range b {
			if v >= 128 {
				return nil, fmt.Errorf("unexpected non-ASCII XML content")
			}
		}
		return strings.NewReader(string(b)), nil
	}
	if err = dec.Decode(&payload); err != nil {
		return nil, fmt.Errorf("XML: %w", err)
	}
	if payload.ID != currencyIDs[currency] {
		return nil, fmt.Errorf("unexpected currency ID %q", payload.ID)
	}
	rates := make([]Rate, 0, len(payload.Records))
	for _, r := range payload.Records {
		date, e := time.Parse("02.01.2006", r.Date)
		if e != nil || date.Before(c.From) || date.After(c.To) {
			return nil, fmt.Errorf("invalid record date %q", r.Date)
		}
		n, e := strconv.Atoi(strings.TrimSpace(r.Nominal))
		if e != nil || n <= 0 {
			return nil, fmt.Errorf("invalid nominal %q", r.Nominal)
		}
		value := strings.ReplaceAll(strings.TrimSpace(r.Value), ",", ".")
		if r.ID != payload.ID || !decimalPattern.MatchString(value) || strings.Trim(value, "0.") == "" {
			return nil, fmt.Errorf("invalid currency/value in record")
		}
		rates = append(rates, Rate{date.Format(time.DateOnly), r.ID, currency, n, value, "CBR"})
	}
	if len(rates) == 0 {
		return nil, fmt.Errorf("empty currency history")
	}
	return rates, nil
}

func collect(ctx context.Context, client *http.Client, c Config, out chan<- Rate) error {
	defer close(out)
	jobs := make(chan string, len(c.Currencies))
	for _, s := range c.Currencies {
		jobs <- s
	}
	close(jobs)
	var wg sync.WaitGroup
	var mu sync.Mutex
	var errs []error
	for i := 0; i < c.Concurrency; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for currency := range jobs {
				if ctx.Err() != nil {
					return
				}
				rates, err := fetch(ctx, client, c, currency)
				if err != nil {
					mu.Lock()
					errs = append(errs, fmt.Errorf("%s: %w", currency, err))
					mu.Unlock()
					continue
				}
				// Drain a completed response even if shutdown was requested meanwhile.
				for _, r := range rates {
					out <- r
				}
			}
		}()
	}
	wg.Wait()
	if ctx.Err() != nil {
		errs = append(errs, ctx.Err())
	}
	return errors.Join(errs...)
}

func writeBatches(w io.Writer, input <-chan Rate, size int, interval time.Duration) (int, error) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	batch := make([]byte, 0)
	count, pending := 0, 0
	var firstErr error
	flush := func() {
		if pending == 0 {
			return
		}
		if firstErr == nil {
			n, err := w.Write(batch)
			if err == nil && n != len(batch) {
				err = io.ErrShortWrite
			}
			if err != nil {
				firstErr = err
			} else {
				count += pending
			}
		}
		batch = batch[:0]
		pending = 0
	}
	for {
		select {
		case r, ok := <-input:
			if !ok {
				flush()
				return count, firstErr
			}
			if firstErr != nil {
				continue
			} // Keep draining so producers cannot deadlock.
			b, err := json.Marshal(r)
			if err != nil {
				firstErr = err
				continue
			}
			batch = append(batch, b...)
			batch = append(batch, '\n')
			pending++
			if pending >= size {
				flush()
			}
		case <-ticker.C:
			flush()
		}
	}
}
