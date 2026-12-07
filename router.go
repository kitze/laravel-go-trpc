package trpc

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"sort"
	"strings"
	"sync"
)

// ProcedureType identifies whether a tRPC procedure is a query or mutation.
type ProcedureType string

const (
	ProcedureQuery    ProcedureType = "query"
	ProcedureMutation ProcedureType = "mutation"
)

// HandlerFunc handles a single tRPC procedure invocation.
// Return `(result, nil)` on success or `(nil, *trpc.Error)` on failure.
type HandlerFunc func(c *Context) (any, error)

// MiddlewareFunc wraps a tRPC HandlerFunc.
type MiddlewareFunc func(next HandlerFunc) HandlerFunc

// Context carries request state, parsed input, and response helpers for a single tRPC call.
type Context struct {
	ctx        context.Context
	req        *http.Request
	path       string
	procType   ProcedureType
	batchIndex int
	rawInput   json.RawMessage
	hasInput   bool
	superJSON  bool
	values     map[string]any
	effects    *ResponseEffects
	onDropped  func(c *Context, op, name string)
}

// Context returns the request's context.Context.
func (c *Context) Context() context.Context {
	if c.ctx != nil {
		return c.ctx
	}
	if c.req != nil {
		return c.req.Context()
	}
	return context.Background()
}

// SetContext replaces the context carried by this tRPC call (e.g. from middleware).
func (c *Context) SetContext(ctx context.Context) {
	c.ctx = ctx
}

// Request returns the underlying *http.Request (may be nil in direct programmatic Call).
func (c *Context) Request() *http.Request {
	return c.req
}

// Headers returns the incoming HTTP request headers.
func (c *Context) Headers() http.Header {
	if c.req == nil {
		return http.Header{}
	}
	return c.req.Header
}

// Path returns the matched procedure path (e.g., "post.timeline").
func (c *Context) Path() string { return c.path }

// ProcedureType returns whether this call is a query or mutation.
func (c *Context) ProcedureType() ProcedureType { return c.procType }

// BatchIndex returns the 0-based index of this call within a batch (0 for single calls).
func (c *Context) BatchIndex() int { return c.batchIndex }

// HasInput reports whether the caller provided an input payload for this procedure.
func (c *Context) HasInput() bool { return c.hasInput }

// RawInput returns the raw JSON bytes of this procedure's input (before SuperJSON unwrapping).
func (c *Context) RawInput() json.RawMessage { return c.rawInput }

// Input decodes this call's input into a generic Go value (with SuperJSON types decoded if enabled).
func (c *Context) Input() (any, error) {
	if !c.hasInput || len(bytes.TrimSpace(c.rawInput)) == 0 {
		return nil, nil
	}
	if c.superJSON {
		v, err := DecodeSuperJSON(c.rawInput)
		if err != nil {
			return nil, WrapError(CodeBadRequest, "Invalid SuperJSON input", err)
		}
		return v, nil
	}
	var out any
	if err := json.Unmarshal(c.rawInput, &out); err != nil {
		return nil, WrapError(CodeBadRequest, "Invalid JSON input", err)
	}
	return out, nil
}

// Bind decodes this call's input into `dst` (typically a pointer to a struct).
// If no input was supplied or the SuperJSON input is `undefined`/`null`, Bind is a no-op and returns nil.
func (c *Context) Bind(dst any) error {
	if dst == nil {
		return nil
	}
	trimmed := bytes.TrimSpace(c.rawInput)
	if !c.hasInput || len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return nil
	}
	if c.superJSON {
		if err := UnmarshalSuperJSON(trimmed, dst); err != nil {
			return WrapError(CodeBadRequest, fmt.Sprintf("Invalid input: %v", err), err)
		}
		return nil
	}
	if err := json.Unmarshal(trimmed, dst); err != nil {
		return WrapError(CodeBadRequest, fmt.Sprintf("Invalid input: %v", err), err)
	}
	return nil
}

// Set stores a per-call value (useful in middleware, e.g., authenticated user).
func (c *Context) Set(key string, val any) {
	if c.values == nil {
		c.values = make(map[string]any)
	}
	c.values[key] = val
}

// Get retrieves a value previously stored via Set.
func (c *Context) Get(key string) (any, bool) {
	if c.values == nil {
		return nil, false
	}
	v, ok := c.values[key]
	return v, ok
}

// ResponseCommitted reports whether HTTP headers have already been written for this call
// (for example, during a JSONL streaming batch where SetHeader/AddHeader/SetCookie cannot
// modify the HTTP response headers).
func (c *Context) ResponseCommitted() bool {
	return c.effects == nil && c.req != nil
}

// Effects returns the request-scoped, concurrency-safe ResponseEffects collector
// shared across single and batched non-streaming HTTP calls (nil on streaming JSONL
// calls after headers are committed or direct in-process Call invocations).
func (c *Context) Effects() *ResponseEffects {
	return c.effects
}

// SetHeader sets a response header (effective on non-streaming responses only; ignored with an
// onError notification if ResponseCommitted() is true on a streaming JSONL response).
func (c *Context) SetHeader(key, value string) {
	if c.effects == nil {
		if c.onDropped != nil {
			c.onDropped(c, "SetHeader", key)
		}
		return
	}
	c.effects.SetHeader(key, value)
}

// AddHeader appends a response header (effective on non-streaming responses only; ignored with an
// onError notification if ResponseCommitted() is true on a streaming JSONL response).
func (c *Context) AddHeader(key, value string) {
	if c.effects == nil {
		if c.onDropped != nil {
			c.onDropped(c, "AddHeader", key)
		}
		return
	}
	c.effects.AddHeader(key, value)
}

// DeleteHeader deletes a response header before headers are written (effective on
// non-streaming responses only; ignored with an onError notification if ResponseCommitted()).
func (c *Context) DeleteHeader(key string) {
	if c.effects == nil {
		if c.onDropped != nil {
			c.onDropped(c, "DeleteHeader", key)
		}
		return
	}
	c.effects.DelHeader(key)
}

// SetCookie attaches a Set-Cookie header to the response (effective on non-streaming responses
// only; ignored with an onError notification if ResponseCommitted() is true on a streaming JSONL
// response).
func (c *Context) SetCookie(cookie *http.Cookie) {
	if cookie == nil {
		return
	}
	if c.effects == nil {
		if c.onDropped != nil {
			c.onDropped(c, "SetCookie", cookie.Name)
		}
		return
	}
	c.effects.SetCookie(cookie)
}

// ClearCookie queues an expired Set-Cookie header to clear name (effective on non-streaming
// responses only; ignored with an onError notification if ResponseCommitted()).
func (c *Context) ClearCookie(name string, opts ...func(*http.Cookie)) {
	if strings.TrimSpace(name) == "" {
		return
	}
	if c.effects == nil {
		if c.onDropped != nil {
			c.onDropped(c, "ClearCookie", name)
		}
		return
	}
	c.effects.ClearCookie(name, opts...)
}

// AddResponseEffect registers a custom ResponseEffect mutator invoked right before HTTP
// headers are written (effective on non-streaming responses only; ignored with an onError
// notification if ResponseCommitted()).
func (c *Context) AddResponseEffect(fn ResponseEffect) {
	if fn == nil {
		return
	}
	if c.effects == nil {
		if c.onDropped != nil {
			c.onDropped(c, "AddResponseEffect", "")
		}
		return
	}
	c.effects.AddEffect(fn)
}

type procedure struct {
	path        string
	procType    ProcedureType
	handler     HandlerFunc
	middlewares []MiddlewareFunc
}

// ErrorHook is invoked whenever a procedure or request fails.
type ErrorHook func(ctx context.Context, path string, err *Error)

// ErrorFormatter customizes the wire ErrorShape before serialization.
type ErrorFormatter func(err *Error, path string, shape ErrorShape) ErrorShape

// ErrorDataFormatter customizes or augments the wire `error.data` map before serialization
// (for example, injecting `errorName`, `zodError` field errors, or domain cause metadata).
// Returning a non-nil map replaces `shape.Data` (preserving standard `code` and `httpStatus`
// fields if omitted); returning nil keeps the existing `data` map unchanged.
type ErrorDataFormatter func(ctx context.Context, err *Error, path string, data map[string]any) map[string]any

// RouterOption configures a Router.
type RouterOption func(*Router)

// WithSuperJSON enables or disables SuperJSON encoding/decoding (default: true).
func WithSuperJSON(enabled bool) RouterOption {
	return func(r *Router) { r.useSuperJSON = enabled }
}

// WithAllowMethodOverride allows POST requests to invoke query procedures (default: true).
// Required by `@trpc/client` `httpBatchStreamLink({ methodOverride: "POST" })`.
func WithAllowMethodOverride(allow bool) RouterOption {
	return func(r *Router) { r.allowMethodOverride = allow }
}

// WithAllowBatching enables or disables `batch=1` requests (default: true).
func WithAllowBatching(allow bool) RouterOption {
	return func(r *Router) { r.allowBatching = allow }
}

// WithMaxBatchSize caps the maximum number of calls in a single batch (default: 100; <=0 disables).
func WithMaxBatchSize(max int) RouterOption {
	return func(r *Router) { r.maxBatchSize = max }
}

// WithMaxBodyBytes caps the request body size in bytes (default: 4 MiB).
func WithMaxBodyBytes(limit int64) RouterOption {
	return func(r *Router) { r.maxBodyBytes = limit }
}

// WithCacheControl sets the default Cache-Control response header (default: "no-store").
func WithCacheControl(val string) RouterOption {
	return func(r *Router) { r.cacheControl = val }
}

// WithBasePath sets a default URL prefix stripped by ServeHTTP (e.g. "/api/trpc").
func WithBasePath(basePath string) RouterOption {
	return func(r *Router) { r.basePath = strings.TrimRight(basePath, "/") }
}

// WithOnError sets a callback invoked on procedure/protocol errors.
func WithOnError(fn ErrorHook) RouterOption {
	return func(r *Router) { r.onError = fn }
}

// WithErrorFormatter customizes the error shape serialized on the wire.
func WithErrorFormatter(fn ErrorFormatter) RouterOption {
	return func(r *Router) { r.errorFormatter = fn }
}

// WithErrorDataFormatter customizes or augments the `data` object of wire error responses.
// Runs before WithErrorFormatter (when both are configured).
func WithErrorDataFormatter(fn ErrorDataFormatter) RouterOption {
	return func(r *Router) { r.errorDataFormatter = fn }
}

// WithErrorMapper registers an ErrorMapper used to map Go sentinel and domain errors
// into structured *TRPCError values automatically across all procedures and request hooks.
func WithErrorMapper(mapper *ErrorMapper) RouterOption {
	return func(r *Router) {
		if mapper == nil {
			return
		}
		r.errorMappers = append(r.errorMappers, func(err error) *Error {
			if mapped, ok := mapper.TryMap(err); ok {
				return mapped
			}
			return nil
		})
	}
}

// WithErrorMapFunc appends a custom ErrorMapFunc to the router's error mapper chain.
func WithErrorMapFunc(fn ErrorMapFunc) RouterOption {
	return func(r *Router) {
		if fn != nil {
			r.errorMappers = append(r.errorMappers, fn)
		}
	}
}

// WithCSRFHook registers a pre-request hook (for example, NewCSRFHook) that validates
// CSRF tokens or request origins and may attach cookies, headers, or context values.
func WithCSRFHook(fn RequestEffectHook) RouterOption {
	return WithRequestHook(fn)
}

// WithRequestHook appends a RequestEffectHook executed before procedure dispatch.
// Multiple hooks run in registration order; any ResponseEffects attached are flushed
// even if a hook returns an error.
func WithRequestHook(fn RequestEffectHook) RouterOption {
	return func(r *Router) {
		if fn != nil {
			r.requestHooks = append(r.requestHooks, fn)
		}
	}
}

// WithResponseEffectsHook registers a PostResponseHook invoked after procedures finish
// on non-streaming HTTP responses, right before ResponseEffects are flushed to the writer.
func WithResponseEffectsHook(fn PostResponseHook) RouterOption {
	return func(r *Router) {
		if fn != nil {
			r.postResponseHooks = append(r.postResponseHooks, fn)
		}
	}
}

// WithResponseEffect registers a ResponseEffect mutator invoked right before HTTP
// headers are written on tRPC responses.
func WithResponseEffect(fn ResponseEffect) RouterOption {
	return func(r *Router) {
		if fn != nil {
			r.responseEffects = append(r.responseEffects, fn)
		}
	}
}

// Router dispatches tRPC v11 queries and mutations over HTTP (batch, single, and JSONL batch streaming).
type Router struct {
	mu                  sync.RWMutex
	procedures          map[string]*procedure
	middlewares         []MiddlewareFunc
	useSuperJSON        bool
	allowMethodOverride bool
	allowBatching       bool
	maxBatchSize        int
	maxBodyBytes        int64
	cacheControl        string
	basePath            string
	onError             ErrorHook
	errorFormatter      ErrorFormatter
	errorDataFormatter  ErrorDataFormatter
	errorMappers        []ErrorMapFunc
	requestHooks        []RequestEffectHook
	postResponseHooks   []PostResponseHook
	responseEffects     []ResponseEffect
}

// NewRouter creates a new tRPC v11 Router with SuperJSON, batching, and method override enabled by default.
func NewRouter(opts ...RouterOption) *Router {
	r := &Router{
		procedures:          make(map[string]*procedure),
		useSuperJSON:        true,
		allowMethodOverride: true,
		allowBatching:       true,
		maxBatchSize:        100,
		maxBodyBytes:        4 << 20, // 4 MiB
		cacheControl:        "no-store",
	}
	for _, opt := range opts {
		if opt != nil {
			opt(r)
		}
	}
	return r
}

// Use appends global middleware executed around every procedure in registration order.
func (r *Router) Use(mw ...MiddlewareFunc) *Router {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.middlewares = append(r.middlewares, mw...)
	return r
}

// Query registers a tRPC query procedure at path (e.g. "post.timeline").
func (r *Router) Query(path string, handler HandlerFunc, mw ...MiddlewareFunc) *Router {
	return r.register(path, ProcedureQuery, handler, mw)
}

// Mutation registers a tRPC mutation procedure at path (e.g. "post.create").
func (r *Router) Mutation(path string, handler HandlerFunc, mw ...MiddlewareFunc) *Router {
	return r.register(path, ProcedureMutation, handler, mw)
}

func (r *Router) register(path string, procType ProcedureType, handler HandlerFunc, mw []MiddlewareFunc) *Router {
	clean := strings.Trim(path, ". /")
	if clean == "" {
		panic("trpc: procedure path cannot be empty")
	}
	if handler == nil {
		panic("trpc: procedure handler cannot be nil for " + clean)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	mwCopy := append([]MiddlewareFunc(nil), mw...)
	r.procedures[clean] = &procedure{
		path:        clean,
		procType:    procType,
		handler:     handler,
		middlewares: mwCopy,
	}
	return r
}

// Group creates a scoped registration helper sharing a dot-delimited prefix and middleware.
// Pass prefix="" to group procedures with shared middleware without adding a path prefix.
func (r *Router) Group(prefix string, mw ...MiddlewareFunc) *Group {
	return &Group{
		router:      r,
		prefix:      strings.Trim(prefix, ". /"),
		middlewares: append([]MiddlewareFunc(nil), mw...),
	}
}

// HasProcedure reports whether a procedure is registered at path.
func (r *Router) HasProcedure(path string) bool {
	r.mu.RLock()
	defer r.mu.RUnlock()
	_, ok := r.procedures[path]
	return ok
}

// Procedures returns a sorted list of all registered procedure paths.
func (r *Router) Procedures() []string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]string, 0, len(r.procedures))
	for k := range r.procedures {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// Group registers procedures under a common dot-prefix and middleware chain.
type Group struct {
	router      *Router
	prefix      string
	middlewares []MiddlewareFunc
}

// Group creates a nested child Group appending subPrefix and additional middleware.
func (g *Group) Group(subPrefix string, mw ...MiddlewareFunc) *Group {
	fullPrefix := joinProcPath(g.prefix, subPrefix)
	combined := make([]MiddlewareFunc, 0, len(g.middlewares)+len(mw))
	combined = append(combined, g.middlewares...)
	combined = append(combined, mw...)
	return &Group{
		router:      g.router,
		prefix:      fullPrefix,
		middlewares: combined,
	}
}

// Use appends middleware to this Group.
func (g *Group) Use(mw ...MiddlewareFunc) *Group {
	g.middlewares = append(g.middlewares, mw...)
	return g
}

// Query registers a query procedure in this Group.
func (g *Group) Query(path string, handler HandlerFunc, mw ...MiddlewareFunc) *Group {
	full := joinProcPath(g.prefix, path)
	combined := append(append([]MiddlewareFunc(nil), g.middlewares...), mw...)
	g.router.register(full, ProcedureQuery, handler, combined)
	return g
}

// Mutation registers a mutation procedure in this Group.
func (g *Group) Mutation(path string, handler HandlerFunc, mw ...MiddlewareFunc) *Group {
	full := joinProcPath(g.prefix, path)
	combined := append(append([]MiddlewareFunc(nil), g.middlewares...), mw...)
	g.router.register(full, ProcedureMutation, handler, combined)
	return g
}

func joinProcPath(prefix, sub string) string {
	p := strings.Trim(prefix, ". /")
	s := strings.Trim(sub, ". /")
	if p == "" {
		return s
	}
	if s == "" {
		return p
	}
	return p + "." + s
}

// Registrar is implemented by both *Router and *Group so generic typed helpers work on either.
type Registrar interface {
	registerTyped(path string, procType ProcedureType, handler HandlerFunc, mw []MiddlewareFunc)
}

func (r *Router) registerTyped(path string, procType ProcedureType, handler HandlerFunc, mw []MiddlewareFunc) {
	r.register(path, procType, handler, mw)
}

func (g *Group) registerTyped(path string, procType ProcedureType, handler HandlerFunc, mw []MiddlewareFunc) {
	full := joinProcPath(g.prefix, path)
	combined := append(append([]MiddlewareFunc(nil), g.middlewares...), mw...)
	g.router.register(full, procType, handler, combined)
}

// QueryTyped registers a strongly-typed tRPC query procedure that automatically binds input `In`.
func QueryTyped[In any, Out any](reg Registrar, path string, fn func(c *Context, in In) (Out, error), mw ...MiddlewareFunc) {
	reg.registerTyped(path, ProcedureQuery, func(c *Context) (any, error) {
		var in In
		if err := c.Bind(&in); err != nil {
			return nil, err
		}
		return fn(c, in)
	}, mw)
}

// MutationTyped registers a strongly-typed tRPC mutation procedure that automatically binds input `In`.
func MutationTyped[In any, Out any](reg Registrar, path string, fn func(c *Context, in In) (Out, error), mw ...MiddlewareFunc) {
	reg.registerTyped(path, ProcedureMutation, func(c *Context) (any, error) {
		var in In
		if err := c.Bind(&in); err != nil {
			return nil, err
		}
		return fn(c, in)
	}, mw)
}
