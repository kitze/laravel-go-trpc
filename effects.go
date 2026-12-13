package trpc

import (
	"context"
	"crypto/subtle"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"sync"
	"time"
)

// HeaderCSRFError is a conventional header name set to "true" on CSRF rejections
// so frontends can distinguish CSRF failures from general 401/403 responses.
const HeaderCSRFError = "csrf-error"

// ResponseEffect mutates an outgoing HTTP response right before headers are written.
type ResponseEffect func(w http.ResponseWriter, req *http.Request)

// RequestEffectHook runs before procedure execution on every HTTP tRPC request.
// It may validate CSRF tokens or request origins, populate context values (such as
// an authenticated session), and queue cookies or headers on effects.
//
// Any cookies or headers recorded on effects are flushed to the HTTP response even
// when RequestEffectHook returns an error (for example, setting `csrf-error: true`
// or clearing an invalid session cookie).
type RequestEffectHook func(ctx context.Context, req *http.Request, effects *ResponseEffects) (context.Context, error)

// PostResponseHook runs after procedures finish on non-streaming HTTP responses
// and before ResponseEffects are flushed to the ResponseWriter.
type PostResponseHook func(ctx context.Context, req *http.Request, effects *ResponseEffects)

type headerOpKind uint8

const (
	headerOpSet headerOpKind = iota + 1
	headerOpAdd
	headerOpDel
)

type headerOp struct {
	kind  headerOpKind
	key   string
	value string
}

type cookieEntry struct {
	key    string
	cookie *http.Cookie
	dedupe bool
}

// ResponseEffects is a concurrency-safe collector for response cookies, headers,
// header deletions, and ResponseEffect mutators shared across a single or batched
// tRPC HTTP request.
type ResponseEffects struct {
	mu        sync.Mutex
	headerOps []headerOp
	cookies   []cookieEntry
	mutators  []ResponseEffect
}

// NewResponseEffects creates an empty ResponseEffects collector.
func NewResponseEffects() *ResponseEffects {
	return &ResponseEffects{}
}

func cookieDedupeKey(c *http.Cookie) string {
	return c.Name + "\x00" + c.Domain + "\x00" + c.Path
}

// SetCookie records a Set-Cookie header, replacing any earlier SetCookie entry
// with the same (Name, Domain, Path) so session updates or ClearCookie calls
// never emit conflicting duplicate headers.
func (e *ResponseEffects) SetCookie(cookie *http.Cookie) {
	if e == nil || cookie == nil {
		return
	}
	cp := *cookie
	key := cookieDedupeKey(&cp)
	e.mu.Lock()
	defer e.mu.Unlock()
	for i := range e.cookies {
		if e.cookies[i].dedupe && e.cookies[i].key == key {
			e.cookies[i].cookie = &cp
			return
		}
	}
	e.cookies = append(e.cookies, cookieEntry{key: key, cookie: &cp, dedupe: true})
}

// AddCookie appends a Set-Cookie header without deduplicating by cookie name.
func (e *ResponseEffects) AddCookie(cookie *http.Cookie) {
	if e == nil || cookie == nil {
		return
	}
	cp := *cookie
	e.mu.Lock()
	defer e.mu.Unlock()
	e.cookies = append(e.cookies, cookieEntry{cookie: &cp, dedupe: false})
}

// ClearCookie queues an expired cookie (Path="/", MaxAge=-1, Unix epoch Expires)
// to clear name in the browser. Optional opts may customize Path, Domain, Secure,
// HttpOnly, or SameSite.
func (e *ResponseEffects) ClearCookie(name string, opts ...func(*http.Cookie)) {
	if e == nil || strings.TrimSpace(name) == "" {
		return
	}
	ck := &http.Cookie{
		Name:    name,
		Value:   "",
		Path:    "/",
		Expires: time.Unix(0, 0).UTC(),
		MaxAge:  -1,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(ck)
		}
	}
	e.SetCookie(ck)
}

// SetHeader sets response header key to value, replacing prior values for key.
func (e *ResponseEffects) SetHeader(key, value string) {
	if e == nil || strings.TrimSpace(key) == "" {
		return
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	e.headerOps = append(e.headerOps, headerOp{kind: headerOpSet, key: key, value: value})
}

// AddHeader appends value to response header key.
func (e *ResponseEffects) AddHeader(key, value string) {
	if e == nil || strings.TrimSpace(key) == "" {
		return
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	e.headerOps = append(e.headerOps, headerOp{kind: headerOpAdd, key: key, value: value})
}

// DelHeader deletes response header key when effects are flushed.
func (e *ResponseEffects) DelHeader(key string) {
	if e == nil || strings.TrimSpace(key) == "" {
		return
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	e.headerOps = append(e.headerOps, headerOp{kind: headerOpDel, key: key})
}

// AddEffect registers a custom ResponseEffect mutator applied right before headers are written.
func (e *ResponseEffects) AddEffect(fn ResponseEffect) {
	if e == nil || fn == nil {
		return
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	e.mutators = append(e.mutators, fn)
}

// Cookie returns a copy of the latest recorded cookie with the given name.
func (e *ResponseEffects) Cookie(name string) (*http.Cookie, bool) {
	if e == nil {
		return nil, false
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	for i := len(e.cookies) - 1; i >= 0; i-- {
		if e.cookies[i].cookie.Name == name {
			cp := *e.cookies[i].cookie
			return &cp, true
		}
	}
	return nil, false
}

// Header returns the effective value for header key after applying recorded header operations.
func (e *ResponseEffects) Header(key string) string {
	if e == nil {
		return ""
	}
	h := make(http.Header)
	e.mu.Lock()
	for _, op := range e.headerOps {
		applyHeaderOp(h, op)
	}
	e.mu.Unlock()
	return h.Get(key)
}

// Apply writes all queued header operations, Set-Cookie headers, and custom
// ResponseEffect mutators onto w.
func (e *ResponseEffects) Apply(w http.ResponseWriter, req *http.Request) {
	if e == nil || w == nil {
		return
	}
	e.mu.Lock()
	ops := slices.Clone(e.headerOps)
	cookies := make([]*http.Cookie, len(e.cookies))
	for i, ce := range e.cookies {
		cp := *ce.cookie
		cookies[i] = &cp
	}
	mutators := slices.Clone(e.mutators)
	e.mu.Unlock()

	h := w.Header()
	for _, op := range ops {
		applyHeaderOp(h, op)
	}
	for _, ck := range cookies {
		http.SetCookie(w, ck)
	}
	for _, fn := range mutators {
		fn(w, req)
	}
}

// ApplyTo applies all queued effects onto w with a nil *http.Request.
func (e *ResponseEffects) ApplyTo(w http.ResponseWriter) {
	e.Apply(w, nil)
}

func applyHeaderOp(h http.Header, op headerOp) {
	switch op.kind {
	case headerOpSet:
		h.Set(op.key, op.value)
	case headerOpAdd:
		h.Add(op.key, op.value)
	case headerOpDel:
		h.Del(op.key)
	}
}

// EffectsResponseWriter wraps an http.ResponseWriter to flush ResponseEffects
// immediately before the first WriteHeader or Write call, while preserving
// http.ResponseController access via Unwrap.
type EffectsResponseWriter struct {
	http.ResponseWriter
	Effects *ResponseEffects
	Request *http.Request
	wrote   bool
}

func (w *EffectsResponseWriter) applyEffectsOnce() {
	if !w.wrote {
		w.wrote = true
		if w.Effects != nil {
			w.Effects.Apply(w.ResponseWriter, w.Request)
		}
	}
}

// WriteHeader applies Effects once and writes statusCode.
func (w *EffectsResponseWriter) WriteHeader(statusCode int) {
	w.applyEffectsOnce()
	w.ResponseWriter.WriteHeader(statusCode)
}

// Write applies Effects once and delegates to the underlying ResponseWriter.
func (w *EffectsResponseWriter) Write(p []byte) (int, error) {
	w.applyEffectsOnce()
	return w.ResponseWriter.Write(p)
}

// FlushError applies Effects once before flushing the underlying ResponseWriter.
// Implementing FlushError ensures http.NewResponseController(w).Flush() applies
// queued headers and cookies before committing the HTTP response.
func (w *EffectsResponseWriter) FlushError() error {
	w.applyEffectsOnce()
	return http.NewResponseController(w.ResponseWriter).Flush()
}

// Unwrap returns the underlying http.ResponseWriter for http.ResponseController.
func (w *EffectsResponseWriter) Unwrap() http.ResponseWriter {
	return w.ResponseWriter
}

// CSRFConfig configures NewCSRFHook for origin and/or double-submit CSRF protection.
type CSRFConfig struct {
	// AllowedOrigins lists trusted origins (for example, "https://app.example.com",
	// "http://localhost:3000", or wildcard subdomain "https://*.example.com").
	AllowedOrigins []string
	// AllowSameHost allows an Origin or Referer whose host matches req.Host.
	AllowSameHost bool
	// RequireOrigin rejects checked requests that omit both Origin and Referer headers.
	RequireOrigin bool
	// CookieName and HeaderName enable constant-time double-submit CSRF token validation
	// when both are non-empty (comparing the cookie value against the request header value).
	CookieName string
	HeaderName string
	// ValidateToken runs an optional custom CSRF check (for example, verifying a signed
	// session anti-CSRF token). Returning a non-nil error rejects the request.
	ValidateToken func(ctx context.Context, req *http.Request) error
	// CheckMethods specifies HTTP methods subject to CSRF checks (defaults to ["POST"]).
	CheckMethods []string
	// ErrorHeader, when non-empty (for example, HeaderCSRFError = "csrf-error"),
	// is set to "true" on the response whenever a CSRF check fails.
	ErrorHeader string
	// ErrorCode sets the tRPC ErrorCode returned on rejection (defaults to CodeForbidden).
	ErrorCode ErrorCode
	// ErrorName sets wire `data.errorName` on rejection (defaults to "CSRFTokenMismatchError").
	ErrorName string
}

// NewCSRFHook builds a RequestEffectHook that enforces Origin/Referer allowlists,
// optional double-submit cookie/header token checks, and optional custom token validation.
func NewCSRFHook(cfg CSRFConfig) RequestEffectHook {
	methods := cfg.CheckMethods
	if len(methods) == 0 {
		methods = []string{http.MethodPost}
	}
	methodSet := make(map[string]struct{}, len(methods))
	for _, m := range methods {
		methodSet[strings.ToUpper(strings.TrimSpace(m))] = struct{}{}
	}

	errCode := cfg.ErrorCode
	if errCode == "" {
		errCode = CodeForbidden
	}
	errName := strings.TrimSpace(cfg.ErrorName)
	if errName == "" {
		errName = "CSRFTokenMismatchError"
	}

	checkOrigins := len(cfg.AllowedOrigins) > 0 || cfg.AllowSameHost || cfg.RequireOrigin
	normalizedAllowed := make([]string, 0, len(cfg.AllowedOrigins))
	for _, o := range cfg.AllowedOrigins {
		if norm := normalizeOrigin(o); norm != "" {
			normalizedAllowed = append(normalizedAllowed, norm)
		}
	}

	reject := func(effects *ResponseEffects, msg string, cause error) (context.Context, error) {
		if cfg.ErrorHeader != "" && effects != nil {
			effects.SetHeader(cfg.ErrorHeader, "true")
		}
		te := WrapError(errCode, msg, cause).WithErrorName(errName)
		return nil, te
	}

	return func(ctx context.Context, req *http.Request, effects *ResponseEffects) (context.Context, error) {
		if req == nil {
			return ctx, nil
		}
		if _, checked := methodSet[strings.ToUpper(req.Method)]; !checked {
			return ctx, nil
		}

		if checkOrigins {
			candidate := strings.TrimSpace(req.Header.Get("Origin"))
			if candidate == "" {
				if ref := strings.TrimSpace(req.Header.Get("Referer")); ref != "" {
					candidate = extractOriginFromURL(ref)
				}
			}
			if candidate == "" {
				if cfg.RequireOrigin {
					return reject(effects, "Missing request Origin header", nil)
				}
			} else if !isOriginAllowed(candidate, req.Host, normalizedAllowed, cfg.AllowSameHost) {
				return reject(effects, "Untrusted request origin", nil)
			}
		}

		if cfg.CookieName != "" && cfg.HeaderName != "" {
			ck, err := req.Cookie(cfg.CookieName)
			headerVal := strings.TrimSpace(req.Header.Get(cfg.HeaderName))
			if err != nil || strings.TrimSpace(ck.Value) == "" || headerVal == "" ||
				subtle.ConstantTimeCompare([]byte(strings.TrimSpace(ck.Value)), []byte(headerVal)) != 1 {
				return reject(effects, "CSRF token mismatch", nil)
			}
		}

		if cfg.ValidateToken != nil {
			if err := cfg.ValidateToken(ctx, req); err != nil {
				return reject(effects, err.Error(), err)
			}
		}

		return ctx, nil
	}
}

func normalizeOrigin(raw string) string {
	trimmed := strings.TrimRight(strings.TrimSpace(raw), "/")
	if trimmed == "" {
		return ""
	}
	u, err := url.Parse(trimmed)
	if err != nil || u.Scheme == "" || u.Host == "" {
		return ""
	}
	return strings.ToLower(u.Scheme) + "://" + strings.ToLower(u.Host)
}

func extractOriginFromURL(raw string) string {
	u, err := url.Parse(strings.TrimSpace(raw))
	if err != nil || u.Scheme == "" || u.Host == "" {
		return ""
	}
	return strings.ToLower(u.Scheme) + "://" + strings.ToLower(u.Host)
}

func isOriginAllowed(candidate, reqHost string, allowed []string, allowSameHost bool) bool {
	norm := normalizeOrigin(candidate)
	if norm == "" {
		return false
	}
	candURL, err := url.Parse(norm)
	if err != nil {
		return false
	}
	if allowSameHost && reqHost != "" && strings.EqualFold(candURL.Host, reqHost) {
		return true
	}
	for _, pattern := range allowed {
		if pattern == norm {
			return true
		}
		if scheme, rest, ok := strings.Cut(pattern, "://*."); ok {
			if strings.EqualFold(candURL.Scheme, scheme) {
				host := strings.ToLower(candURL.Host)
				suffix := "." + rest
				if strings.HasSuffix(host, suffix) && len(host) > len(suffix) {
					return true
				}
			}
		}
	}
	return false
}
