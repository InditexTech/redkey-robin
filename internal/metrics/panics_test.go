// SPDX-FileCopyrightText: 2026 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

package metrics

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/inditextech/redkey-robin/internal/panics"
)

// A cycle whose collection panics (here, for real: the collector has no runtime configuration) is contained,
// logged with its stack and counted, so the loop that called it goes on with the next one.
func TestCollector_CollectProtectedContainsAPanic(t *testing.T) {
	var logs bytes.Buffer
	c := &Collector{logger: slog.New(slog.NewTextHandler(&logs, nil))}
	before := panics.Count(panics.MetricsCycle)

	c.collectProtected(context.Background())

	if got := panics.Count(panics.MetricsCycle) - before; got != 1 {
		t.Errorf("the panics counter grew by %v, want 1", got)
	}
	for _, want := range []string{"level=ERROR", "component=metrics-cycle", "nil pointer"} {
		if !strings.Contains(logs.String(), want) {
			t.Errorf("the log does not say %q:\n%s", want, logs.String())
		}
	}
}

// A handler that panics fails its own request with a 500, is logged and counted, and the server keeps serving.
func TestRecoverHandlerContainsAPanicAndKeepsServing(t *testing.T) {
	var logs bytes.Buffer
	mux := http.NewServeMux()
	mux.HandleFunc("/boom", func(http.ResponseWriter, *http.Request) { panic("handler broke") })
	mux.HandleFunc("/ok", func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("fine")) })
	srv := httptest.NewServer(recoverHandler(mux, slog.New(slog.NewTextHandler(&logs, nil))))
	defer srv.Close()
	before := panics.Count(panics.MetricsHandler)

	boom, err := http.Get(srv.URL + "/boom")
	if err != nil {
		t.Fatal(err)
	}
	_ = boom.Body.Close()
	ok, err := http.Get(srv.URL + "/ok")
	if err != nil {
		t.Fatalf("the server stopped serving after a handler panicked: %v", err)
	}
	body, _ := io.ReadAll(ok.Body)
	_ = ok.Body.Close()

	if boom.StatusCode != http.StatusInternalServerError {
		t.Errorf("the request that panicked got %d, want 500", boom.StatusCode)
	}
	if ok.StatusCode != http.StatusOK || string(body) != "fine" {
		t.Errorf("the next request got %d %q, want 200 fine", ok.StatusCode, body)
	}
	if got := panics.Count(panics.MetricsHandler) - before; got != 1 {
		t.Errorf("the panics counter grew by %v, want 1", got)
	}
	if !strings.Contains(logs.String(), "panic=\"handler broke\"") {
		t.Errorf("the log does not carry the value of the panic:\n%s", logs.String())
	}
}
