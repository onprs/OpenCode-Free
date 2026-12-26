package catalog

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestParseFreeModelsRaw(t *testing.T) {
	payload := `{
		"object": "list",
		"data": [
			{
				"id": "big-pickle",
				"type": "chat",
				"description": "Reasoning model",
				"cost": {"text": {"input": {"price": 0, "cache": {"read": 0}}, "output": {"price": 0}}}
			},
			{
				"id": "paid-model",
				"type": "chat",
				"cost": {"text": {"input": {"price": 0}, "output": {"price": 1.5}}}
			},
			{
				"id": "bool-price",
				"type": "chat",
				"cost": {"text": {"input": {"price": false}, "output": {"price": 0}}}
			},
			{
				"id": "decision-free",
				"type": "decision",
				"cost": {"text": {"input": {"price": 0}, "output": {"price": 0}}}
			},
			{
				"id": "multimodal-paid-image",
				"type": "chat",
				"cost": {"text": {"input": {"price": 0}, "output": {"price": 0}}, "image": {"price": 0.01}}
			},
			{
				"id": "big-pickle",
				"type": "chat",
				"cost": {"text": {"input": {"price": 0}, "output": {"price": 0}}}
			},
			{
				"id": "beam-free",
				"cost": {"text": {"input": {"price": 0}, "output": {"price": 0}}}
			}
		]
	}`

	models, ids, err := ParseFreeModelsRaw([]byte(payload))
	if err != nil {
		t.Fatalf("ParseFreeModelsRaw error: %v", err)
	}
	if len(ids) != 2 || ids[0] != "big-pickle" || ids[1] != "beam-free" {
		t.Fatalf("unexpected filtered free models: %v", ids)
	}

	var first map[string]any
	if err := json.Unmarshal(models[0], &first); err != nil {
		t.Fatalf("unmarshal preserved model: %v", err)
	}
	if first["description"] != "Reasoning model" {
		t.Fatalf("expected all original upstream fields preserved")
	}
}

func TestDiscoveryHTTPFetchAndFallback(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer public" {
			t.Errorf("expected Bearer public header, got %q", r.Header.Get("Authorization"))
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"object":"list","data":[{"id":"mimo-free","type":"chat","cost":{"text":{"input":{"price":0},"output":{"price":0}}}}]}`))
	}))
	defer srv.Close()

	d := New(srv.URL, "big-pickle", "", "latest", "2.5.1", "cli", 5*time.Minute, func() *http.Client { return srv.Client() }, nil)
	if err := d.RefreshOnce(context.Background()); err != nil {
		t.Fatalf("RefreshOnce failed: %v", err)
	}
	if got := d.ResolveModel("unknown-model"); got != "mimo-free" {
		t.Fatalf("expected fallback to discovered default mimo-free, got %s", got)
	}
	if got := d.ResolveModel("mimo-free"); got != "mimo-free" {
		t.Fatalf("expected valid free model kept, got %s", got)
	}
}
