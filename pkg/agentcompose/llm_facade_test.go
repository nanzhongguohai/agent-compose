package agentcompose

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/labstack/echo/v4"

	agentcomposev1 "agent-compose/proto/agentcompose/v1"
)

func TestIsRuntimeLLMFacadeRequestMatchesOnlyRegisteredPOSTRoutes(t *testing.T) {
	valid := []string{
		"/api/runtime/sessions/session-1/llm/openai/v1/responses",
		"/api/runtime/sessions/session-1/llm/openai/v1/chat/completions",
		"/api/runtime/sessions/session-1/llm/anthropic/v1/messages",
	}
	for _, path := range valid {
		req := httptest.NewRequest(http.MethodPost, path, nil)
		if !IsRuntimeLLMFacadeRequest(req) {
			t.Fatalf("IsRuntimeLLMFacadeRequest(%q) = false, want true", path)
		}
	}

	invalid := []struct {
		method string
		path   string
	}{
		{http.MethodGet, "/api/runtime/sessions/session-1/llm/openai/v1/responses"},
		{http.MethodPost, "/api/runtime/sessions/session-1/llm/openai/v1/responses/extra"},
		{http.MethodPost, "/api/runtime/sessions/session-1/not-llm/openai/v1/responses"},
		{http.MethodPost, "/api/runtime/sessions/session-1/llm/openai/v1/unknown"},
		{http.MethodPost, "/api/runtime/sessions/session-1/llm/anthropic/v1/messages/extra"},
		{http.MethodPost, "/api/other/session-1/llm/openai/v1/responses"},
	}
	for _, tc := range invalid {
		req := httptest.NewRequest(tc.method, tc.path, nil)
		if IsRuntimeLLMFacadeRequest(req) {
			t.Fatalf("IsRuntimeLLMFacadeRequest(%s %q) = true, want false", tc.method, tc.path)
		}
	}
}

func TestRuntimeLLMFacadeForwardsWithSessionToken(t *testing.T) {
	ctx := context.Background()
	t.Setenv("LLM_API_KEY", "")
	t.Setenv("OPENAI_API_KEY", "")
	service, _, _ := newTestServiceAPIHarness(t)
	service.config.LLMAPIKey = "provider-key"

	var gotAuth string
	var gotRuntimeAuth string
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth = r.Header.Get("Authorization")
		gotRuntimeAuth = r.Header.Get("X-Runtime-Auth")
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"id":"resp-facade","model":"model-a","status":"completed","output_text":"ok"}`))
	}))
	t.Cleanup(upstream.Close)
	service.config.LLMAPIEndpoint = upstream.URL
	service.llm.client = upstream.Client()

	session, err := service.store.CreateSession(ctx, "facade", "", "boxlite", "guest:latest", "", SessionTypeManual, nil, nil, nil)
	if err != nil {
		t.Fatalf("CreateSession returned error: %v", err)
	}
	session.Summary.VMStatus = VMStatusRunning
	if err := service.store.UpdateSession(ctx, session); err != nil {
		t.Fatalf("UpdateSession returned error: %v", err)
	}
	tokenValue, token, err := newLLMFacadeToken(session.Summary.ID, "model-a", "default", llmAPIProtocolResponses, "test", "run-1")
	if err != nil {
		t.Fatalf("newLLMFacadeToken returned error: %v", err)
	}
	token.ExpiresAt = time.Now().Add(time.Hour)
	if err := service.configDB.SaveLLMFacadeToken(ctx, token); err != nil {
		t.Fatalf("SaveLLMFacadeToken returned error: %v", err)
	}

	app := echo.New()
	registerRuntimeLLMFacadeRoutes(app, service)
	req := httptest.NewRequest(http.MethodPost, "/api/runtime/sessions/"+session.Summary.ID+"/llm/openai/v1/responses", bytes.NewBufferString(`{"model":"model-a","input":"hello"}`))
	req.Header.Set("Authorization", "Bearer "+tokenValue)
	req.Header.Set("X-Runtime-Auth", "should-not-forward")
	rec := httptest.NewRecorder()
	app.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("facade status = %d, body = %s", rec.Code, rec.Body.String())
	}
	if gotAuth != "Bearer provider-key" {
		t.Fatalf("upstream Authorization = %q, want provider auth", gotAuth)
	}
	if gotRuntimeAuth != "" {
		t.Fatalf("runtime sensitive header forwarded: %q", gotRuntimeAuth)
	}

	req = httptest.NewRequest(http.MethodPost, "/api/runtime/sessions/"+session.Summary.ID+"/llm/openai/v1/responses", bytes.NewBufferString(`{"model":"model-a","input":"hello"}`))
	rec = httptest.NewRecorder()
	app.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("missing token status = %d, want 401", rec.Code)
	}
}

func TestRuntimeLLMFacadeFlushesSSEResponses(t *testing.T) {
	ctx := context.Background()
	t.Setenv("LLM_API_KEY", "")
	t.Setenv("OPENAI_API_KEY", "")
	service, _, _ := newTestServiceAPIHarness(t)
	service.config.LLMAPIKey = "provider-key"

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("event: message\ndata: hello\n\n"))
		if flusher, ok := w.(http.Flusher); ok {
			flusher.Flush()
		}
		_, _ = w.Write([]byte("event: done\ndata: [DONE]\n\n"))
	}))
	t.Cleanup(upstream.Close)
	service.config.LLMAPIEndpoint = upstream.URL
	service.llm.client = upstream.Client()

	session, err := service.store.CreateSession(ctx, "facade-sse", "", "boxlite", "guest:latest", "", SessionTypeManual, nil, nil, nil)
	if err != nil {
		t.Fatalf("CreateSession returned error: %v", err)
	}
	session.Summary.VMStatus = VMStatusRunning
	if err := service.store.UpdateSession(ctx, session); err != nil {
		t.Fatalf("UpdateSession returned error: %v", err)
	}
	tokenValue, token, err := newLLMFacadeToken(session.Summary.ID, "model-a", "default", llmAPIProtocolResponses, "test", "run-1")
	if err != nil {
		t.Fatalf("newLLMFacadeToken returned error: %v", err)
	}
	token.ExpiresAt = time.Now().Add(time.Hour)
	if err := service.configDB.SaveLLMFacadeToken(ctx, token); err != nil {
		t.Fatalf("SaveLLMFacadeToken returned error: %v", err)
	}

	app := echo.New()
	registerRuntimeLLMFacadeRoutes(app, service)
	req := httptest.NewRequest(http.MethodPost, "/api/runtime/sessions/"+session.Summary.ID+"/llm/openai/v1/responses", bytes.NewBufferString(`{"model":"model-a","input":"hello","stream":true}`))
	req.Header.Set("Authorization", "Bearer "+tokenValue)
	rec := httptest.NewRecorder()
	app.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("facade status = %d, body = %s", rec.Code, rec.Body.String())
	}
	if !rec.Flushed {
		t.Fatalf("sse response was not flushed")
	}
	if got := rec.Header().Get("Content-Type"); !strings.Contains(got, "text/event-stream") {
		t.Fatalf("Content-Type = %q, want text/event-stream", got)
	}
	if body := rec.Body.String(); !strings.Contains(body, "event: raw") || !strings.Contains(body, "event: response.completed") {
		t.Fatalf("unexpected SSE body: %q", body)
	}
}

func TestRuntimeLLMAnthropicFacadeForwardsWithSessionToken(t *testing.T) {
	ctx := context.Background()
	t.Setenv("ANTHROPIC_API_KEY", "")
	service, _, _ := newTestServiceAPIHarness(t)

	var gotAPIKey string
	var gotAuth string
	var gotVersion string
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/messages" {
			t.Errorf("upstream path = %q, want /v1/messages", r.URL.Path)
		}
		gotAPIKey = r.Header.Get("x-api-key")
		gotAuth = r.Header.Get("Authorization")
		gotVersion = r.Header.Get("anthropic-version")
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"id":"msg_facade","type":"message","model":"claude-test","content":[{"type":"text","text":"ok"}]}`))
	}))
	t.Cleanup(upstream.Close)
	service.llm.client = upstream.Client()
	if err := service.configDB.UpsertDefaultLLMConfig(ctx, LLMProvider{
		ID:             "anthropic",
		Name:           "anthropic",
		ProviderType:   llmProviderFamilyAnthropic,
		DefaultWireAPI: llmAPIProtocolMessages,
		BaseURL:        upstream.URL,
		APIKey:         "provider-key",
		AuthHeader:     "x-api-key",
		AuthScheme:     "",
		HeadersJSON:    `{"anthropic-version":"2023-06-01"}`,
		Weight:         10,
		Enabled:        true,
		Scope:          llmProviderScopeSystem,
	}, LLMModel{ID: "claude-test", Name: "claude-test", Enabled: true, Scope: llmProviderScopeSystem}); err != nil {
		t.Fatalf("UpsertDefaultLLMConfig returned error: %v", err)
	}

	session, err := service.store.CreateSession(ctx, "facade-claude", "", "boxlite", "guest:latest", "", SessionTypeManual, nil, nil, nil)
	if err != nil {
		t.Fatalf("CreateSession returned error: %v", err)
	}
	session.Summary.VMStatus = VMStatusRunning
	if err := service.store.UpdateSession(ctx, session); err != nil {
		t.Fatalf("UpdateSession returned error: %v", err)
	}
	tokenValue, token, err := newLLMFacadeToken(session.Summary.ID, "claude-test", "anthropic", llmAPIProtocolMessages, "test", "run-1")
	if err != nil {
		t.Fatalf("newLLMFacadeToken returned error: %v", err)
	}
	token.ExpiresAt = time.Now().Add(time.Hour)
	if err := service.configDB.SaveLLMFacadeToken(ctx, token); err != nil {
		t.Fatalf("SaveLLMFacadeToken returned error: %v", err)
	}

	app := echo.New()
	registerRuntimeLLMFacadeRoutes(app, service)
	req := httptest.NewRequest(http.MethodPost, "/api/runtime/sessions/"+session.Summary.ID+"/llm/anthropic/v1/messages", bytes.NewBufferString(`{"model":"claude-test","messages":[{"role":"user","content":"hello"}]}`))
	req.Header.Set("Authorization", "Bearer "+tokenValue)
	req.Header.Set("anthropic-version", "2023-06-01")
	rec := httptest.NewRecorder()
	app.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("facade status = %d, body = %s", rec.Code, rec.Body.String())
	}
	if gotAPIKey != "provider-key" {
		t.Fatalf("upstream x-api-key = %q, want provider key", gotAPIKey)
	}
	if gotAuth != "" {
		t.Fatalf("runtime Authorization forwarded to anthropic upstream: %q", gotAuth)
	}
	if gotVersion != "2023-06-01" {
		t.Fatalf("upstream anthropic-version = %q, want 2023-06-01", gotVersion)
	}
}

func TestRuntimeLLMOpenAIResponsesFacadeBridgesToAnthropicProvider(t *testing.T) {
	ctx := context.Background()
	t.Setenv("LLM_API_KEY", "")
	t.Setenv("OPENAI_API_KEY", "")
	t.Setenv("ANTHROPIC_API_KEY", "")
	service, _, _ := newTestServiceAPIHarness(t)

	var gotPath string
	var gotBody string
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		body, _ := io.ReadAll(r.Body)
		gotBody = string(body)
		if r.Header.Get("x-api-key") != "provider-key" {
			t.Errorf("upstream x-api-key = %q, want provider-key", r.Header.Get("x-api-key"))
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"id":"msg_bridge","type":"message","role":"assistant","model":"claude-test","content":[{"type":"text","text":"bridged"}],"stop_reason":"end_turn","usage":{"input_tokens":3,"output_tokens":4}}`))
	}))
	t.Cleanup(upstream.Close)
	service.llm.client = upstream.Client()
	if err := service.configDB.UpsertDefaultLLMConfig(ctx, LLMProvider{
		ID:             "anthropic",
		Name:           "anthropic",
		ProviderType:   llmProviderFamilyAnthropic,
		DefaultWireAPI: llmAPIProtocolMessages,
		BaseURL:        upstream.URL,
		APIKey:         "provider-key",
		AuthHeader:     "x-api-key",
		AuthScheme:     "",
		HeadersJSON:    `{"anthropic-version":"2023-06-01"}`,
		Weight:         1,
		Enabled:        true,
		Scope:          llmProviderScopeSystem,
	}, LLMModel{ID: "claude-test", Name: "claude-test", Enabled: true, Scope: llmProviderScopeSystem}); err != nil {
		t.Fatalf("UpsertDefaultLLMConfig returned error: %v", err)
	}
	session := createRunningLLMFacadeSession(t, ctx, service, "bridge-openai-anthropic")
	tokenValue, token, err := newLLMFacadeToken(session.Summary.ID, "claude-test", "anthropic", llmAPIProtocolResponses, "test", "run-1")
	if err != nil {
		t.Fatalf("newLLMFacadeToken returned error: %v", err)
	}
	token.ExpiresAt = time.Now().Add(time.Hour)
	if err := service.configDB.SaveLLMFacadeToken(ctx, token); err != nil {
		t.Fatalf("SaveLLMFacadeToken returned error: %v", err)
	}

	app := echo.New()
	registerRuntimeLLMFacadeRoutes(app, service)
	req := httptest.NewRequest(http.MethodPost, "/api/runtime/sessions/"+session.Summary.ID+"/llm/openai/v1/responses", bytes.NewBufferString(`{"model":"claude-test","input":"hello"}`))
	req.Header.Set("Authorization", "Bearer "+tokenValue)
	rec := httptest.NewRecorder()
	app.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("facade status = %d, body = %s", rec.Code, rec.Body.String())
	}
	if gotPath != "/v1/messages" {
		t.Fatalf("upstream path = %q, want /v1/messages", gotPath)
	}
	if !strings.Contains(gotBody, `"messages"`) || !strings.Contains(gotBody, `"model":"claude-test"`) {
		t.Fatalf("upstream body was not anthropic messages: %s", gotBody)
	}
	if body := rec.Body.String(); !strings.Contains(body, `"object":"response"`) || !strings.Contains(body, "bridged") {
		t.Fatalf("facade body was not openai responses: %s", body)
	}
}

func TestRuntimeLLMAnthropicFacadeBridgesToOpenAIResponsesProvider(t *testing.T) {
	ctx := context.Background()
	t.Setenv("LLM_API_KEY", "")
	t.Setenv("OPENAI_API_KEY", "")
	t.Setenv("ANTHROPIC_API_KEY", "")
	t.Setenv("ANTHROPIC_AUTH_TOKEN", "")
	service, _, _ := newTestServiceAPIHarness(t)

	var gotPath string
	var gotBody string
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		body, _ := io.ReadAll(r.Body)
		gotBody = string(body)
		if r.Header.Get("Authorization") != "Bearer provider-key" {
			t.Errorf("upstream Authorization = %q, want provider auth", r.Header.Get("Authorization"))
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"id":"resp_bridge","object":"response","status":"completed","model":"gpt-test","output":[{"type":"message","role":"assistant","content":[{"type":"output_text","text":"bridged"}]}],"usage":{"input_tokens":3,"output_tokens":4,"total_tokens":7}}`))
	}))
	t.Cleanup(upstream.Close)
	service.llm.client = upstream.Client()
	if err := service.configDB.UpsertDefaultLLMConfig(ctx, LLMProvider{
		ID:             "default",
		Name:           "default",
		ProviderType:   llmProviderFamilyOpenAI,
		DefaultWireAPI: llmAPIProtocolResponses,
		BaseURL:        upstream.URL,
		APIKey:         "provider-key",
		AuthHeader:     "Authorization",
		AuthScheme:     "Bearer",
		HeadersJSON:    `{}`,
		Weight:         1,
		Enabled:        true,
		Scope:          llmProviderScopeSystem,
	}, LLMModel{ID: "gpt-test", Name: "gpt-test", Enabled: true, Scope: llmProviderScopeSystem}); err != nil {
		t.Fatalf("UpsertDefaultLLMConfig returned error: %v", err)
	}
	session := createRunningLLMFacadeSession(t, ctx, service, "bridge-anthropic-openai")
	tokenValue, token, err := newLLMFacadeToken(session.Summary.ID, "gpt-test", "default", llmAPIProtocolMessages, "test", "run-1")
	if err != nil {
		t.Fatalf("newLLMFacadeToken returned error: %v", err)
	}
	token.ExpiresAt = time.Now().Add(time.Hour)
	if err := service.configDB.SaveLLMFacadeToken(ctx, token); err != nil {
		t.Fatalf("SaveLLMFacadeToken returned error: %v", err)
	}

	app := echo.New()
	registerRuntimeLLMFacadeRoutes(app, service)
	req := httptest.NewRequest(http.MethodPost, "/api/runtime/sessions/"+session.Summary.ID+"/llm/anthropic/v1/messages", bytes.NewBufferString(`{"model":"gpt-test","max_tokens":64,"messages":[{"role":"user","content":"hello"}]}`))
	req.Header.Set("Authorization", "Bearer "+tokenValue)
	rec := httptest.NewRecorder()
	app.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("facade status = %d, body = %s", rec.Code, rec.Body.String())
	}
	if gotPath != "/v1/responses" {
		t.Fatalf("upstream path = %q, want /v1/responses", gotPath)
	}
	if !strings.Contains(gotBody, `"input"`) || !strings.Contains(gotBody, `"model":"gpt-test"`) {
		t.Fatalf("upstream body was not openai responses: %s", gotBody)
	}
	if body := rec.Body.String(); !strings.Contains(body, `"type":"message"`) || !strings.Contains(body, "bridged") {
		t.Fatalf("facade body was not anthropic messages: %s", body)
	}
}

func TestAnthropicProviderCanBootstrapFromGenericLLMAPIKey(t *testing.T) {
	ctx := context.Background()
	t.Setenv("ANTHROPIC_API_KEY", "")
	t.Setenv("ANTHROPIC_BASE_URL", "")
	t.Setenv("ANTHROPIC_API_ENDPOINT", "")
	service, _, _ := newTestServiceAPIHarness(t)
	t.Setenv("LLM_API_KEY", "generic-provider-key")
	t.Setenv("LLM_API_ENDPOINT", "https://anthropic.example.invalid/v1/messages")

	target, err := resolveLLMTargetForProviderFamily(ctx, service.config, service.configDB, llmProviderFamilyAnthropic, "claude-test")
	if err != nil {
		t.Fatalf("resolveLLMTargetForProviderFamily returned error: %v", err)
	}
	if target.Provider.ID != "anthropic" {
		t.Fatalf("provider id = %q, want anthropic", target.Provider.ID)
	}
	if target.Headers.Get("x-api-key") != "generic-provider-key" {
		t.Fatalf("x-api-key = %q, want generic provider key", target.Headers.Get("x-api-key"))
	}
	if target.Provider.BaseURL != "https://anthropic.example.invalid/v1" {
		t.Fatalf("provider base url = %q, want normalized anthropic base url", target.Provider.BaseURL)
	}
	if target.Endpoint != "https://anthropic.example.invalid/v1/messages" {
		t.Fatalf("endpoint = %q, want anthropic messages endpoint", target.Endpoint)
	}
}

func TestRuntimeLLMTargetDoesNotTreatGenericOpenAIEndpointAsAnthropic(t *testing.T) {
	ctx := context.Background()
	t.Setenv("ANTHROPIC_API_KEY", "")
	t.Setenv("ANTHROPIC_AUTH_TOKEN", "")
	t.Setenv("ANTHROPIC_BASE_URL", "")
	t.Setenv("ANTHROPIC_API_ENDPOINT", "")
	t.Setenv("ANTHROPIC_MODEL", "")
	t.Setenv("CLAUDE_MODEL", "")
	t.Setenv("LLM_API_KEY", "generic-provider-key")
	t.Setenv("LLM_API_ENDPOINT", "https://openai.example.invalid/v1/responses")
	service, _, _ := newTestServiceAPIHarness(t)

	target, err := resolveRuntimeLLMTarget(ctx, service.config, service.configDB, "gpt-test", "")
	if err != nil {
		t.Fatalf("resolveRuntimeLLMTarget returned error: %v", err)
	}
	if target.Provider.ID != "default" {
		t.Fatalf("provider id = %q, want default openai provider", target.Provider.ID)
	}
	if target.Provider.ProviderType != llmProviderFamilyOpenAI {
		t.Fatalf("provider type = %q, want openai", target.Provider.ProviderType)
	}
}

func createRunningLLMFacadeSession(t *testing.T, ctx context.Context, service *Service, title string) *Session {
	t.Helper()
	session, err := service.store.CreateSession(ctx, title, "", "boxlite", "guest:latest", "", SessionTypeManual, nil, nil, nil)
	if err != nil {
		t.Fatalf("CreateSession returned error: %v", err)
	}
	session.Summary.VMStatus = VMStatusRunning
	if err := service.store.UpdateSession(ctx, session); err != nil {
		t.Fatalf("UpdateSession returned error: %v", err)
	}
	return session
}

func TestAnthropicProviderCanBootstrapFromAuthToken(t *testing.T) {
	ctx := context.Background()
	t.Setenv("ANTHROPIC_API_KEY", "")
	t.Setenv("ANTHROPIC_AUTH_TOKEN", "auth-token")
	t.Setenv("ANTHROPIC_BASE_URL", "https://aiapi.chaitin.net")
	service, _, _ := newTestServiceAPIHarness(t)

	target, err := resolveLLMTargetForProviderFamily(ctx, service.config, service.configDB, llmProviderFamilyAnthropic, "kimi-k2.6")
	if err != nil {
		t.Fatalf("resolveLLMTargetForProviderFamily returned error: %v", err)
	}
	if target.Headers.Get("Authorization") != "Bearer auth-token" {
		t.Fatalf("Authorization = %q, want bearer auth token", target.Headers.Get("Authorization"))
	}
	if target.Headers.Get("x-api-key") != "" {
		t.Fatalf("x-api-key = %q, want empty when auth token is used", target.Headers.Get("x-api-key"))
	}
	if target.Provider.BaseURL != "https://aiapi.chaitin.net/v1" {
		t.Fatalf("provider base url = %q, want normalized aiapi base url", target.Provider.BaseURL)
	}
}

func TestProviderForwardHeadersFiltersManagedHeaders(t *testing.T) {
	headers, err := providerForwardHeaders(LLMProvider{
		APIKey:      "provider-key",
		AuthHeader:  "Authorization",
		AuthScheme:  "Bearer",
		HeadersJSON: `{"Content-Type":"text/plain","Authorization":"Bearer wrong","X-Provider":"ok"}`,
	})
	if err != nil {
		t.Fatalf("providerForwardHeaders returned error: %v", err)
	}
	if got := headers.Get("Content-Type"); got != "" {
		t.Fatalf("Content-Type = %q, want filtered", got)
	}
	if got := headers.Get("Authorization"); got != "Bearer provider-key" {
		t.Fatalf("Authorization = %q, want provider auth", got)
	}
	if got := headers.Get("X-Provider"); got != "ok" {
		t.Fatalf("X-Provider = %q, want ok", got)
	}
}

func TestNewLLMFacadeTokenDoesNotExpireByDefault(t *testing.T) {
	ctx := context.Background()
	service, _, _ := newTestServiceAPIHarness(t)
	tokenValue, token, err := newLLMFacadeToken("session-1", "model-a", "default", llmAPIProtocolResponses, "test", "run-1")
	if err != nil {
		t.Fatalf("newLLMFacadeToken returned error: %v", err)
	}
	if !token.ExpiresAt.IsZero() {
		t.Fatalf("ExpiresAt = %v, want zero for session-scoped token", token.ExpiresAt)
	}
	if err := service.configDB.SaveLLMFacadeToken(ctx, token); err != nil {
		t.Fatalf("SaveLLMFacadeToken returned error: %v", err)
	}
	stored, err := service.configDB.GetLLMFacadeToken(ctx, tokenValue)
	if err != nil {
		t.Fatalf("GetLLMFacadeToken returned error: %v", err)
	}
	if !stored.ExpiresAt.IsZero() {
		t.Fatalf("stored ExpiresAt = %v, want zero for session-scoped token", stored.ExpiresAt)
	}
}

func TestManagedRuntimeEnvMapKeepsFacadeKeyAliases(t *testing.T) {
	userEnv := runtimeEnvMap([]SessionEnvVar{
		{Name: "LLM_API_ENDPOINT", Value: "https://provider.example.invalid/v1"},
		{Name: "OPENAI_API_KEY", Value: "provider-key"},
		{Name: "DATABASE_PASSWORD", Value: "db-secret", Secret: true},
	})
	if _, ok := userEnv["OPENAI_API_KEY"]; ok {
		t.Fatalf("OPENAI_API_KEY leaked from user runtime env: %#v", userEnv)
	}
	if userEnv["DATABASE_PASSWORD"] != "db-secret" {
		t.Fatalf("DATABASE_PASSWORD = %q, want db-secret", userEnv["DATABASE_PASSWORD"])
	}

	managedEnv := managedRuntimeEnvMap([]SessionEnvVar{
		{Name: "LLM_API_ENDPOINT", Value: "http://agent-compose.test/api/runtime/sessions/s1/llm/openai/v1"},
		{Name: "LLM_API_KEY", Value: "facade-token"},
		{Name: "LLM_API_PROTOCOL", Value: llmAPIProtocolResponses},
		{Name: "OPENAI_API_KEY", Value: "facade-token"},
	})
	if managedEnv["OPENAI_API_KEY"] != "facade-token" {
		t.Fatalf("managed OPENAI_API_KEY = %q, want facade token", managedEnv["OPENAI_API_KEY"])
	}
	if managedEnv["LLM_API_KEY"] != "facade-token" {
		t.Fatalf("managed LLM_API_KEY = %q, want facade token", managedEnv["LLM_API_KEY"])
	}
	if managedEnv["LLM_API_ENDPOINT"] != "http://agent-compose.test/api/runtime/sessions/s1/llm/openai/v1" {
		t.Fatalf("managed LLM_API_ENDPOINT = %q, want facade endpoint", managedEnv["LLM_API_ENDPOINT"])
	}
}

func TestEnsureSessionLLMFacadeConfigUsesRequestedModel(t *testing.T) {
	ctx := context.Background()
	service, _, _ := newTestServiceAPIHarness(t)
	service.config.RuntimeBaseURL = "http://agent-compose.test"
	if err := service.configDB.UpsertDefaultLLMConfig(ctx, LLMProvider{
		ID:             "default",
		Name:           "default",
		ProviderType:   llmProviderFamilyOpenAI,
		DefaultWireAPI: llmAPIProtocolResponses,
		BaseURL:        "https://llm.example.invalid/v1",
		APIKey:         "provider-key",
		AuthHeader:     "Authorization",
		AuthScheme:     "Bearer",
		HeadersJSON:    "{}",
		Weight:         1,
		Enabled:        true,
		Scope:          llmProviderScopeSystem,
	}, LLMModel{ID: "model-a", Name: "model-a", DefaultModel: true, Enabled: true, Scope: llmProviderScopeSystem}); err != nil {
		t.Fatalf("UpsertDefaultLLMConfig model-a returned error: %v", err)
	}
	if err := service.configDB.UpsertDefaultLLMConfig(ctx, LLMProvider{
		ID:             "default",
		Name:           "default",
		ProviderType:   llmProviderFamilyOpenAI,
		DefaultWireAPI: llmAPIProtocolResponses,
		BaseURL:        "https://llm.example.invalid/v1",
		APIKey:         "provider-key",
		AuthHeader:     "Authorization",
		AuthScheme:     "Bearer",
		HeadersJSON:    "{}",
		Weight:         1,
		Enabled:        true,
		Scope:          llmProviderScopeSystem,
	}, LLMModel{ID: "model-b", Name: "model-b", DefaultModel: false, Enabled: true, Scope: llmProviderScopeSystem}); err != nil {
		t.Fatalf("UpsertDefaultLLMConfig model-b returned error: %v", err)
	}
	session := createRunningLLMFacadeSession(t, ctx, service, "requested-model")

	env, err := ensureSessionLLMFacadeConfig(ctx, service.config, service.configDB, session, "codex", "model-b", "test", "run-1")
	if err != nil {
		t.Fatalf("ensureSessionLLMFacadeConfig returned error: %v", err)
	}
	if env["AGENT_COMPOSE_SESSION_TOKEN"] == "" {
		t.Fatalf("AGENT_COMPOSE_SESSION_TOKEN missing from managed env: %#v", env)
	}
	if env["LLM_API_KEY"] != env["AGENT_COMPOSE_SESSION_TOKEN"] {
		t.Fatalf("LLM_API_KEY = %q, want facade token alias", env["LLM_API_KEY"])
	}
	if env["LLM_API_ENDPOINT"] != "http://agent-compose.test/api/runtime/sessions/"+session.Summary.ID+"/llm/openai/v1" {
		t.Fatalf("LLM_API_ENDPOINT = %q, want facade endpoint alias", env["LLM_API_ENDPOINT"])
	}
	configPath := filepath.Join(hostSessionHome(session), ".codex", "config.toml")
	payload, err := os.ReadFile(configPath)
	if err != nil {
		t.Fatalf("ReadFile(%s) returned error: %v", configPath, err)
	}
	if !strings.Contains(string(payload), `model = "model-b"`) {
		t.Fatalf("codex config did not use requested model-b: %s", string(payload))
	}
}

func TestForbiddenRuntimeLLMHeaderDoesNotOvermatchAuthSubstring(t *testing.T) {
	if forbiddenRuntimeLLMHeader("X-Authored-By") {
		t.Fatalf("X-Authored-By should not be treated as a sensitive auth header")
	}
	if !forbiddenRuntimeLLMHeader("X-Runtime-Auth") {
		t.Fatalf("X-Runtime-Auth should be treated as sensitive")
	}
	if !forbiddenRuntimeLLMHeader("X-Session-Token") {
		t.Fatalf("X-Session-Token should be treated as sensitive")
	}
}

func TestCreateSessionFiltersLLMProviderKeysFromPersistedEnv(t *testing.T) {
	ctx := context.Background()
	service, _, _ := newTestServiceAPIHarness(t)
	if _, err := service.configDB.ReplaceGlobalEnv(ctx, []SessionEnvVar{
		{Name: "OPENAI_API_KEY", Value: "global-provider-key", Secret: false},
		{Name: "ANTHROPIC_AUTH_TOKEN", Value: "global-provider-key", Secret: false},
		{Name: "GOOGLE_API_KEY", Value: "global-provider-key", Secret: false},
		{Name: "SAFE_ENV", Value: "safe", Secret: false},
		{Name: "SAFE_SECRET_ENV", Value: "safe-secret", Secret: true},
	}); err != nil {
		t.Fatalf("ReplaceGlobalEnv returned error: %v", err)
	}
	resp, err := service.sessions.CreateSession(ctx, connect.NewRequest(&agentcomposev1.CreateSessionRequest{
		Title: "env-filter",
		EnvItems: []*agentcomposev1.SessionEnvVar{
			{Name: "LLM_API_KEY", Value: "request-provider-key", Secret: false},
			{Name: "GEMINI_API_KEY", Value: "request-provider-key", Secret: false},
			{Name: "REQUEST_ENV", Value: "request", Secret: false},
			{Name: "REQUEST_SECRET_ENV", Value: "request-secret", Secret: true},
		},
	}))
	if err != nil {
		t.Fatalf("CreateSession returned error: %v", err)
	}
	session, err := service.store.GetSession(ctx, resp.Msg.GetSession().GetSummary().GetSessionId())
	if err != nil {
		t.Fatalf("GetSession returned error: %v", err)
	}
	env := sessionEnvMap(session.EnvItems)
	for _, name := range []string{"OPENAI_API_KEY", "LLM_API_KEY", "ANTHROPIC_AUTH_TOKEN", "GOOGLE_API_KEY", "GEMINI_API_KEY"} {
		if _, ok := env[name]; ok {
			t.Fatalf("%s persisted in session env: %#v", name, session.EnvItems)
		}
	}
	if env["SAFE_ENV"] != "safe" || env["REQUEST_ENV"] != "request" {
		t.Fatalf("safe env missing after filter: %#v", session.EnvItems)
	}
	if env["SAFE_SECRET_ENV"] != "safe-secret" || env["REQUEST_SECRET_ENV"] != "request-secret" {
		t.Fatalf("non-LLM secret env missing after filter: %#v", session.EnvItems)
	}
	for _, item := range session.EnvItems {
		if strings.Contains(item.Value, "provider-key") {
			t.Fatalf("provider key value persisted: %#v", session.EnvItems)
		}
	}
}

func TestRuntimeEnvMapKeepsNonLLMSecretEnv(t *testing.T) {
	env := runtimeEnvMap([]SessionEnvVar{
		{Name: "DATABASE_PASSWORD", Value: "db-secret", Secret: true},
		{Name: "OPENAI_API_KEY", Value: "provider-key", Secret: true},
	})
	if env["DATABASE_PASSWORD"] != "db-secret" {
		t.Fatalf("DATABASE_PASSWORD = %q, want non-LLM secret env to be preserved", env["DATABASE_PASSWORD"])
	}
	if _, ok := env["OPENAI_API_KEY"]; ok {
		t.Fatalf("OPENAI_API_KEY leaked into runtime env: %#v", env)
	}
}
