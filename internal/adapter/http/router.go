package http

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"log/slog"
	"math"
	"net"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/YKalisjati/forge/internal/adapter/redis"
	"github.com/YKalisjati/forge/pkg/health"
	"github.com/YKalisjati/forge/pkg/logger"
	"github.com/YKalisjati/forge/pkg/metrics"
)

// ServerOptions configures HTTP handler behaviors.
type ServerOptions struct {
	Registry            *health.Registry
	Logger              *slog.Logger
	JobHandler          *JobHandler
	RateLimiter         redis.RateLimiter
	Metrics             *metrics.Metrics
	AuthEnabled         bool
	AuthKeys            []string
	ProtectMetrics      bool
	TrustedProxies      []string
	CORSAllowedOrigins  []string
	HideReadinessErrors bool
}

// NewRouter constructs the HTTP handler with standard middleware and routes.
func NewRouter(opts ServerOptions) http.Handler {
	if opts.Metrics == nil {
		opts.Metrics = metrics.Default()
	}
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}

	r := chi.NewRouter()

	// Base middleware stack
	r.Use(SecurityHeadersMiddleware)
	if len(opts.CORSAllowedOrigins) > 0 {
		r.Use(CORSMiddleware(opts.CORSAllowedOrigins))
	}
	r.Use(CorrelationMiddleware)
	r.Use(MetricsMiddleware(opts.Metrics))
	r.Use(StructuredLoggerMiddleware(opts.Logger))
	r.Use(middleware.Recoverer)

	// Liveness & readiness probes
	r.Get("/healthz", HandleLiveness(opts.Registry))
	r.Get("/readyz", HandleReadinessWithOptions(opts.Registry, opts.Logger, opts.HideReadinessErrors))

	// Prometheus metrics endpoint (optionally protected by AuthMiddleware)
	metricsHandler := promhttp.HandlerFor(opts.Metrics.Registry, promhttp.HandlerOpts{})
	if opts.AuthEnabled && opts.ProtectMetrics {
		r.With(AuthMiddleware(opts.AuthKeys, opts.Metrics, opts.Logger)).Handle("/metrics", metricsHandler)
	} else {
		r.Handle("/metrics", metricsHandler)
	}

	// API v1 routes
	if opts.JobHandler != nil {
		r.Route("/v1/jobs", func(sub chi.Router) {
			// Apply rate limiting before auth to mitigate brute-force and scraping across all /v1/jobs endpoints
			if opts.RateLimiter != nil {
				sub.Use(RateLimitMiddlewareWithTrustedProxies(opts.RateLimiter, opts.Metrics, opts.Logger, opts.TrustedProxies))
			}
			if opts.AuthEnabled {
				sub.Use(AuthMiddleware(opts.AuthKeys, opts.Metrics, opts.Logger))
			}
			sub.Post("/", opts.JobHandler.HandleSubmitJob)
			sub.Get("/", opts.JobHandler.HandleListJobs)
			sub.Get("/{id}", opts.JobHandler.HandleGetJob)
		})
	}

	return r
}

// SecurityHeadersMiddleware attaches standard OWASP HTTP security headers to every response.
func SecurityHeadersMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h := w.Header()
		h.Set("X-Content-Type-Options", "nosniff")
		h.Set("X-Frame-Options", "DENY")
		h.Set("Content-Security-Policy", "default-src 'none'; frame-ancestors 'none'")
		h.Set("Referrer-Policy", "no-referrer")
		h.Set("Permissions-Policy", "geolocation=(), microphone=(), camera=()")
		h.Set("Cache-Control", "no-store")
		if r.TLS != nil || strings.EqualFold(r.Header.Get("X-Forwarded-Proto"), "https") {
			h.Set("Strict-Transport-Security", "max-age=63072000; includeSubDomains")
		}
		next.ServeHTTP(w, r)
	})
}

// CORSMiddleware enforces an explicit origin allowlist without reflecting untrusted origins.
func CORSMiddleware(allowedOrigins []string) func(http.Handler) http.Handler {
	allowed := make(map[string]struct{}, len(allowedOrigins))
	for _, o := range allowedOrigins {
		allowed[o] = struct{}{}
	}
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			origin := r.Header.Get("Origin")
			if origin != "" {
				w.Header().Add("Vary", "Origin")
				if _, ok := allowed[origin]; ok {
					w.Header().Set("Access-Control-Allow-Origin", origin)
					w.Header().Set("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
					w.Header().Set("Access-Control-Allow-Headers", "Authorization, Content-Type, Idempotency-Key, X-API-Key, X-Request-ID, X-Correlation-ID")
					w.Header().Set("Access-Control-Max-Age", "600")
				}
			}
			if r.Method == http.MethodOptions {
				w.WriteHeader(http.StatusNoContent)
				return
			}
			next.ServeHTTP(w, r)
		})
	}
}

// AuthMiddleware enforces API key authentication via Authorization: Bearer <key> or X-API-Key: <key>
// using constant-time comparison to prevent timing side-channel attacks.
func AuthMiddleware(validKeys []string, m *metrics.Metrics, log *slog.Logger) func(http.Handler) http.Handler {
	keyBytes := make([][]byte, 0, len(validKeys))
	for _, k := range validKeys {
		if k != "" {
			keyBytes = append(keyBytes, []byte(k))
		}
	}

	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			token := extractAPIKey(r)
			if token == "" || !matchAnyKeyConstantTime([]byte(token), keyBytes) {
				if m != nil && m.AuthFailuresTotal != nil {
					m.AuthFailuresTotal.Inc()
				}
				if log != nil {
					log.WarnContext(r.Context(), "authentication failed",
						slog.String("method", r.Method),
						slog.String("path", normalizePath(r.URL.Path)),
						slog.String("remote_addr", r.RemoteAddr),
					)
				}
				w.Header().Set("WWW-Authenticate", `Bearer realm="forge"`)
				WriteProblem(w, ProblemDetails{
					Type:     "https://forge.dev/errors/unauthorized",
					Title:    "Unauthorized",
					Status:   http.StatusUnauthorized,
					Detail:   "Valid authentication credentials are required to access this resource.",
					Instance: r.URL.Path,
					Code:     "UNAUTHORIZED",
				})
				return
			}

			next.ServeHTTP(w, r)
		})
	}
}

func extractAPIKey(r *http.Request) string {
	authHeader := strings.TrimSpace(r.Header.Get("Authorization"))
	if len(authHeader) > 7 && strings.EqualFold(authHeader[:7], "Bearer ") {
		return strings.TrimSpace(authHeader[7:])
	}
	return strings.TrimSpace(r.Header.Get("X-API-Key"))
}

func matchAnyKeyConstantTime(candidate []byte, validKeys [][]byte) bool {
	matched := 0
	for _, k := range validKeys {
		if len(candidate) == len(k) && subtle.ConstantTimeCompare(candidate, k) == 1 {
			matched = 1
		}
	}
	return matched == 1
}

type contextKey string

// RequestIDKey is the context key for the correlation request ID.
const RequestIDKey contextKey = "request_id"

// CorrelationIDKey is the context key for the distributed correlation ID.
const CorrelationIDKey contextKey = "correlation_id"

// CorrelationMiddleware ensures each request has sanitized X-Request-ID and X-Correlation-ID headers and context values.
func CorrelationMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		reqID := sanitizeHeaderID(r.Header.Get("X-Request-ID"))
		if reqID == "" {
			reqID = uuid.NewString()
		}
		w.Header().Set("X-Request-ID", reqID)

		corrID := sanitizeHeaderID(r.Header.Get("X-Correlation-ID"))
		if corrID == "" {
			corrID = reqID
		}
		w.Header().Set("X-Correlation-ID", corrID)

		ctx := r.Context()
		ctx = context.WithValue(ctx, RequestIDKey, reqID)
		ctx = context.WithValue(ctx, logger.RequestIDKey, reqID)
		ctx = context.WithValue(ctx, CorrelationIDKey, corrID)
		ctx = context.WithValue(ctx, logger.CorrelationIDKey, corrID)

		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

// sanitizeHeaderID prevents header/log injection by enforcing a max length (128) and strict character allowlist.
func sanitizeHeaderID(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" || len(s) > 128 {
		return ""
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		valid := (c >= 'a' && c <= 'z') ||
			(c >= 'A' && c <= 'Z') ||
			(c >= '0' && c <= '9') ||
			c == '-' || c == '_' || c == '.'
		if !valid {
			return ""
		}
	}
	return s
}

// RequestIDMiddleware retains backwards compatibility for RequestIDKey.
func RequestIDMiddleware(next http.Handler) http.Handler {
	return CorrelationMiddleware(next)
}

// MetricsMiddleware tracks in-flight requests, request counts, and latency distributions.
func MetricsMiddleware(m *metrics.Metrics) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			m.APIActiveRequests.Inc()
			defer m.APIActiveRequests.Dec()

			start := time.Now()
			ww := middleware.NewWrapResponseWriter(w, r.ProtoMajor)

			next.ServeHTTP(ww, r)

			duration := time.Since(start)
			endpoint := normalizePath(r.URL.Path)
			m.ObserveHTTPRequest(r.Method, endpoint, ww.Status(), duration)
		})
	}
}

// normalizePath converts variable route segments into normalized low-cardinality labels.
func normalizePath(path string) string {
	if strings.HasPrefix(path, "/v1/jobs/") {
		return "/v1/jobs/{id}"
	}
	switch path {
	case "/v1/jobs", "/v1/jobs/":
		return "/v1/jobs"
	case "/healthz":
		return "/healthz"
	case "/readyz":
		return "/readyz"
	case "/metrics":
		return "/metrics"
	default:
		return path
	}
}

// RateLimitMiddleware enforces configurable submission rate limiting with a fail-open policy.
// By default, X-Forwarded-For is ignored to prevent client IP spoofing unless trusted proxies are configured.
func RateLimitMiddleware(limiter redis.RateLimiter, m *metrics.Metrics, log *slog.Logger) func(http.Handler) http.Handler {
	return RateLimitMiddlewareWithTrustedProxies(limiter, m, log, nil)
}

// RateLimitMiddlewareWithTrustedProxies enforces rate limiting while only trusting X-Forwarded-For
// when the direct peer IP matches one of the configured trusted proxy IPs or CIDRs.
func RateLimitMiddlewareWithTrustedProxies(limiter redis.RateLimiter, m *metrics.Metrics, log *slog.Logger, trustedProxies []string) func(http.Handler) http.Handler {
	trustedNets, trustedIPs := parseTrustedProxies(trustedProxies)

	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			clientIP := resolveClientIP(r, trustedNets, trustedIPs)

			res, err := limiter.Allow(r.Context(), clientIP)
			w.Header().Set("X-RateLimit-Limit", strconv.Itoa(res.Limit))
			w.Header().Set("X-RateLimit-Remaining", strconv.Itoa(res.Remaining))
			w.Header().Set("X-RateLimit-Reset", strconv.FormatInt(res.ResetAt.Unix(), 10))

			if err != nil {
				// Record limiter failure metric and log warning
				if m != nil {
					m.RateLimitErrorsTotal.Inc()
				}
				if log != nil {
					log.WarnContext(r.Context(), "rate limiter error, falling open",
						slog.String("error", err.Error()),
						slog.String("client_ip", clientIP),
					)
				}
			}

			if !res.Allowed {
				if m != nil {
					m.RateLimitExceededTotal.Inc()
				}
				retryAfter := math.Ceil(time.Until(res.ResetAt).Seconds())
				if retryAfter < 1 {
					retryAfter = 1
				}
				w.Header().Set("Retry-After", strconv.Itoa(int(retryAfter)))
				WriteProblem(w, ProblemDetails{
					Type:   "https://forge.dev/errors/rate-limit-exceeded",
					Title:  "Too Many Requests",
					Status: http.StatusTooManyRequests,
					Detail: "Rate limit exceeded. Try again later.",
					Code:   "RATE_LIMIT_EXCEEDED",
				})
				return
			}

			next.ServeHTTP(w, r)
		})
	}
}

func parseTrustedProxies(entries []string) ([]*net.IPNet, []net.IP) {
	var nets []*net.IPNet
	var ips []net.IP
	for _, entry := range entries {
		if _, cidr, err := net.ParseCIDR(entry); err == nil {
			nets = append(nets, cidr)
			continue
		}
		if ip := net.ParseIP(entry); ip != nil {
			ips = append(ips, ip)
		}
	}
	return nets, ips
}

func isTrustedProxy(peerIP net.IP, nets []*net.IPNet, ips []net.IP) bool {
	if peerIP == nil {
		return false
	}
	for _, ip := range ips {
		if ip.Equal(peerIP) {
			return true
		}
	}
	for _, n := range nets {
		if n.Contains(peerIP) {
			return true
		}
	}
	return false
}

func resolveClientIP(r *http.Request, trustedNets []*net.IPNet, trustedIPs []net.IP) string {
	peerHost, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		peerHost = r.RemoteAddr
	}
	peerIP := net.ParseIP(strings.TrimSpace(peerHost))

	if len(trustedNets) > 0 || len(trustedIPs) > 0 {
		if isTrustedProxy(peerIP, trustedNets, trustedIPs) {
			if xff := r.Header.Get("X-Forwarded-For"); xff != "" {
				first := xff
				if idx := strings.Index(xff, ","); idx != -1 {
					first = xff[:idx]
				}
				first = strings.TrimSpace(first)
				if net.ParseIP(first) != nil {
					return first
				}
			}
		}
	}

	if peerHost == "" {
		return "unknown"
	}
	return peerHost
}

// StructuredLoggerMiddleware logs each HTTP request using slog.
func StructuredLoggerMiddleware(log *slog.Logger) func(http.Handler) http.Handler {
	if log == nil {
		log = slog.Default()
	}
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			start := time.Now()
			ww := middleware.NewWrapResponseWriter(w, r.ProtoMajor)

			defer func() {
				duration := time.Since(start)
				log.InfoContext(r.Context(), "http_request",
					slog.String("method", r.Method),
					slog.String("path", r.URL.Path),
					slog.Int("status", ww.Status()),
					slog.Int("bytes", ww.BytesWritten()),
					slog.Duration("duration", duration),
					slog.String("remote_addr", r.RemoteAddr),
				)
			}()

			next.ServeHTTP(ww, r)
		})
	}
}

// HandleLiveness returns the liveness probe response.
func HandleLiveness(reg *health.Registry) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if reg == nil {
			w.WriteHeader(http.StatusOK)
			_ = json.NewEncoder(w).Encode(health.LivenessResponse{Status: health.StatusPass, Service: "forge-api"})
			return
		}
		res := reg.Liveness()
		w.WriteHeader(http.StatusOK)
		_ = json.NewEncoder(w).Encode(res)
	}
}

// HandleReadiness returns the readiness probe response.
func HandleReadiness(reg *health.Registry) http.HandlerFunc {
	return HandleReadinessWithOptions(reg, slog.Default(), false)
}

// HandleReadinessWithOptions returns the readiness probe response, optionally hiding internal dependency error details.
func HandleReadinessWithOptions(reg *health.Registry, log *slog.Logger, hideErrors bool) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if reg == nil {
			w.WriteHeader(http.StatusOK)
			_ = json.NewEncoder(w).Encode(health.ReadinessResponse{Status: health.StatusPass})
			return
		}
		res := reg.Readiness(r.Context())
		if hideErrors {
			for name, check := range res.Checks {
				if check.Status == health.StatusFail && check.Error != "" {
					if log != nil {
						log.WarnContext(r.Context(), "readiness dependency check failed",
							slog.String("dependency", name),
							slog.String("error", check.Error),
						)
					}
					check.Error = "dependency unavailable"
					res.Checks[name] = check
				}
			}
		}
		if res.Status == health.StatusPass {
			w.WriteHeader(http.StatusOK)
		} else {
			w.WriteHeader(http.StatusServiceUnavailable)
		}

		_ = json.NewEncoder(w).Encode(res)
	}
}
