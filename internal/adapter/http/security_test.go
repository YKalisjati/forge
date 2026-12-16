package http

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/YKalisjati/forge/internal/adapter/redis"
	appJob "github.com/YKalisjati/forge/internal/app/job"
	domainJob "github.com/YKalisjati/forge/internal/domain/job"
	"github.com/YKalisjati/forge/pkg/health"
	"github.com/YKalisjati/forge/pkg/metrics"
)

type recordingRateLimiter struct {
	lastKey string
	allowed bool
}

func (r *recordingRateLimiter) Allow(_ context.Context, key string) (redis.Result, error) {
	r.lastKey = key
	return redis.Result{
		Allowed:   r.allowed,
		Limit:     10,
		Remaining: 9,
		ResetAt:   time.Now().Add(time.Second),
	}, nil
}

func TestOWASP_SecurityHeadersPresent(t *testing.T) {
	router := NewRouter(ServerOptions{})

	req := httptest.NewRequest(http.MethodGet, "/healthz", nil)
	req.Header.Set("X-Forwarded-Proto", "https")
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)

	expected := map[string]string{
		"X-Content-Type-Options":    "nosniff",
		"X-Frame-Options":           "DENY",
		"Content-Security-Policy":   "default-src 'none'; frame-ancestors 'none'",
		"Referrer-Policy":           "no-referrer",
		"Cache-Control":             "no-store",
		"Strict-Transport-Security": "max-age=63072000; includeSubDomains",
	}

	for header, want := range expected {
		if got := rec.Header().Get(header); got != want {
			t.Errorf("header %s = %q, want %q", header, got, want)
		}
	}
}

func TestOWASP_AuthMiddlewareAndKeyRotation(t *testing.T) {
	svc := &mockJobService{
		listFunc: func(_ context.Context, _ domainJob.Filter) ([]*domainJob.Job, *domainJob.Cursor, bool, error) {
			return []*domainJob.Job{}, nil, false, nil
		},
	}
	reg := prometheus.NewRegistry()
	m := metrics.New(reg)

	router := NewRouter(ServerOptions{
		JobHandler:     NewJobHandler(svc, 1024),
		Metrics:        m,
		AuthEnabled:    true,
		AuthKeys:       []string{"test-key-aaaaaaaaaaaaaaaa", "test-key-bbbbbbbbbbbbbbbb"},
		ProtectMetrics: true,
	})

	// 1. Missing credentials -> 401
	req := httptest.NewRequest(http.MethodGet, "/v1/jobs", nil)
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 without key, got %d", rec.Code)
	}
	if rec.Header().Get("WWW-Authenticate") == "" {
		t.Errorf("expected WWW-Authenticate header on 401")
	}

	// 2. Wrong credentials -> 401
	reqBad := httptest.NewRequest(http.MethodGet, "/v1/jobs", nil)
	reqBad.Header.Set("Authorization", "Bearer wrong-key")
	recBad := httptest.NewRecorder()
	router.ServeHTTP(recBad, reqBad)
	if recBad.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 with wrong key, got %d", recBad.Code)
	}

	// 3. Protected /metrics without key -> 401
	reqMetricsUnauth := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	recMetricsUnauth := httptest.NewRecorder()
	router.ServeHTTP(recMetricsUnauth, reqMetricsUnauth)
	if recMetricsUnauth.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 on protected /metrics, got %d", recMetricsUnauth.Code)
	}

	// 4. Valid primary key via Authorization: Bearer -> 200
	reqPrimary := httptest.NewRequest(http.MethodGet, "/v1/jobs", nil)
	reqPrimary.Header.Set("Authorization", "Bearer test-key-aaaaaaaaaaaaaaaa")
	recPrimary := httptest.NewRecorder()
	router.ServeHTTP(recPrimary, reqPrimary)
	if recPrimary.Code != http.StatusOK {
		t.Fatalf("expected 200 with primary Bearer key, got %d", recPrimary.Code)
	}

	// 5. Valid secondary key via X-API-Key (rotation) -> 200
	reqSecondary := httptest.NewRequest(http.MethodGet, "/v1/jobs", nil)
	reqSecondary.Header.Set("X-API-Key", "test-key-bbbbbbbbbbbbbbbb")
	recSecondary := httptest.NewRecorder()
	router.ServeHTTP(recSecondary, reqSecondary)
	if recSecondary.Code != http.StatusOK {
		t.Fatalf("expected 200 with secondary X-API-Key, got %d", recSecondary.Code)
	}

	// 6. Health probe remains accessible without auth
	reqHealth := httptest.NewRequest(http.MethodGet, "/healthz", nil)
	recHealth := httptest.NewRecorder()
	router.ServeHTTP(recHealth, reqHealth)
	if recHealth.Code != http.StatusOK {
		t.Fatalf("expected 200 on /healthz, got %d", recHealth.Code)
	}

	// 7. Verify auth failures counter incremented in /metrics
	reqMetricsAuth := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	reqMetricsAuth.Header.Set("X-API-Key", "test-key-aaaaaaaaaaaaaaaa")
	recMetricsAuth := httptest.NewRecorder()
	router.ServeHTTP(recMetricsAuth, reqMetricsAuth)
	if recMetricsAuth.Code != http.StatusOK {
		t.Fatalf("expected 200 on /metrics with valid key, got %d", recMetricsAuth.Code)
	}
	if !strings.Contains(recMetricsAuth.Body.String(), "forge_api_auth_failures_total 3") {
		t.Errorf("expected forge_api_auth_failures_total 3, got body:\n%s", recMetricsAuth.Body.String())
	}
}

func TestOWASP_RateLimiterIgnoresUntrustedXForwardedFor(t *testing.T) {
	limiter := &recordingRateLimiter{allowed: true}
	dummy := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})

	// Untrusted peer spoofing X-Forwarded-For -> must use RemoteAddr
	mwUntrusted := RateLimitMiddlewareWithTrustedProxies(limiter, nil, nil, nil)(dummy)
	req := httptest.NewRequest(http.MethodPost, "/v1/jobs", nil)
	req.RemoteAddr = "198.51.100.25:4321"
	req.Header.Set("X-Forwarded-For", "203.0.113.99")
	mwUntrusted.ServeHTTP(httptest.NewRecorder(), req)
	if limiter.lastKey != "198.51.100.25" {
		t.Fatalf("expected untrusted X-Forwarded-For to be ignored (key=198.51.100.25), got %q", limiter.lastKey)
	}

	// Trusted proxy CIDR -> honors X-Forwarded-For first IP
	mwTrusted := RateLimitMiddlewareWithTrustedProxies(limiter, nil, nil, []string{"10.0.0.0/8"})(dummy)
	reqTrusted := httptest.NewRequest(http.MethodPost, "/v1/jobs", nil)
	reqTrusted.RemoteAddr = "10.0.1.5:8080"
	reqTrusted.Header.Set("X-Forwarded-For", "203.0.113.42, 10.0.1.5")
	mwTrusted.ServeHTTP(httptest.NewRecorder(), reqTrusted)
	if limiter.lastKey != "203.0.113.42" {
		t.Fatalf("expected trusted proxy X-Forwarded-For (key=203.0.113.42), got %q", limiter.lastKey)
	}
}

func TestOWASP_CorrelationHeaderSanitization(t *testing.T) {
	router := NewRouter(ServerOptions{})

	// Inject newline/CRLF and oversized value
	req := httptest.NewRequest(http.MethodGet, "/healthz", nil)
	req.Header.Set("X-Request-ID", "bad\r\ninjected-header")
	req.Header.Set("X-Correlation-ID", strings.Repeat("a", 200))
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)

	gotReqID := rec.Header().Get("X-Request-ID")
	if _, err := uuid.Parse(gotReqID); err != nil {
		t.Errorf("expected invalid X-Request-ID to be replaced by UUID, got %q", gotReqID)
	}

	gotCorrID := rec.Header().Get("X-Correlation-ID")
	if gotCorrID != gotReqID {
		t.Errorf("expected oversized X-Correlation-ID to fallback to reqID %q, got %q", gotReqID, gotCorrID)
	}
}

func TestOWASP_StrictInputValidation(t *testing.T) {
	svc := &mockJobService{
		submitFunc: func(_ context.Context, _ *string, _ appJob.SubmitJobInput) (*appJob.SubmitResult, error) {
			return &appJob.SubmitResult{Job: &domainJob.Job{ID: uuid.New()}}, nil
		},
		listFunc: func(_ context.Context, _ domainJob.Filter) ([]*domainJob.Job, *domainJob.Cursor, bool, error) {
			return []*domainJob.Job{}, nil, false, nil
		},
	}
	router := NewRouter(ServerOptions{JobHandler: NewJobHandler(svc, 1024)})

	t.Run("rejects unknown JSON fields", func(t *testing.T) {
		body := `{"type":"report.generate","payload":{"a":1},"unexpected_admin":true}`
		req := httptest.NewRequest(http.MethodPost, "/v1/jobs", bytes.NewBufferString(body))
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		if rec.Code != http.StatusBadRequest {
			t.Errorf("expected 400 for unknown field, got %d", rec.Code)
		}
	})

	t.Run("rejects excessive delay_seconds", func(t *testing.T) {
		body := `{"type":"report.generate","payload":{"a":1},"delay_seconds":999999999}`
		req := httptest.NewRequest(http.MethodPost, "/v1/jobs", bytes.NewBufferString(body))
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		if rec.Code != http.StatusUnprocessableEntity {
			t.Errorf("expected 422 for excessive delay_seconds, got %d", rec.Code)
		}
	})

	t.Run("rejects oversized cursor on GET /v1/jobs", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "/v1/jobs?cursor="+strings.Repeat("A", 600), nil)
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		if rec.Code != http.StatusUnprocessableEntity {
			t.Errorf("expected 422 for oversized cursor, got %d", rec.Code)
		}
	})

	t.Run("rejects unsupported type filter on GET /v1/jobs", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "/v1/jobs?type=malicious.exec", nil)
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		if rec.Code != http.StatusUnprocessableEntity {
			t.Errorf("expected 422 for unsupported type filter, got %d", rec.Code)
		}
	})
}

func TestOWASP_ReadinessHidesInternalErrorsInProduction(t *testing.T) {
	reg := health.NewRegistry("forge-api")
	reg.Register("postgres", func(_ context.Context) (float64, error) {
		return 0, errors.New("failed to connect to user=forge_user 10.0.0.5:5432")
	})

	router := NewRouter(ServerOptions{
		Registry:            reg,
		HideReadinessErrors: true,
	})

	req := httptest.NewRequest(http.MethodGet, "/readyz", nil)
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)

	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503, got %d", rec.Code)
	}

	var resp health.ReadinessResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("failed to decode readiness response: %v", err)
	}
	if resp.Checks["postgres"].Error != "dependency unavailable" {
		t.Errorf("expected sanitized error message, got %q", resp.Checks["postgres"].Error)
	}
}

func TestOWASP_CORSAllowlist(t *testing.T) {
	router := NewRouter(ServerOptions{
		CORSAllowedOrigins: []string{"https://app.forge.dev"},
	})

	// Allowed origin
	reqAllowed := httptest.NewRequest(http.MethodGet, "/healthz", nil)
	reqAllowed.Header.Set("Origin", "https://app.forge.dev")
	recAllowed := httptest.NewRecorder()
	router.ServeHTTP(recAllowed, reqAllowed)
	if got := recAllowed.Header().Get("Access-Control-Allow-Origin"); got != "https://app.forge.dev" {
		t.Errorf("expected allowed CORS origin, got %q", got)
	}

	// Disallowed origin must not be reflected
	reqDenied := httptest.NewRequest(http.MethodGet, "/healthz", nil)
	reqDenied.Header.Set("Origin", "https://evil.example.com")
	recDenied := httptest.NewRecorder()
	router.ServeHTTP(recDenied, reqDenied)
	if got := recDenied.Header().Get("Access-Control-Allow-Origin"); got != "" {
		t.Errorf("expected no CORS header for untrusted origin, got %q", got)
	}
}
