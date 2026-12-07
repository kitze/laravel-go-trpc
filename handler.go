package trpc

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"mime"
	"net/http"
	"net/url"
	"runtime/debug"
	"strconv"
	"strings"
	"sync"
)

// HTTPHandler returns an http.Handler mounted at basePath (e.g. "/api/trpc").
func (r *Router) HTTPHandler(basePath string) http.Handler {
	cleanBase := strings.TrimRight(basePath, "/")
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		r.serveHTTPWithBase(w, req, cleanBase)
	})
}

// ServeHTTP implements http.Handler using the Router's configured basePath (or req.PathValue("path")).
func (r *Router) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	r.serveHTTPWithBase(w, req, r.basePath)
}

// Call invokes a procedure directly in-process (useful for SSR loaders and unit tests).
// Input is marshaled through SuperJSON if enabled on the router.
func (r *Router) Call(ctx context.Context, path string, input any) (any, error) {
	var raw json.RawMessage
	var hasInput bool
	if input != nil {
		hasInput = true
		var b []byte
		var err error
		if r.useSuperJSON {
			b, err = MarshalSuperJSON(input)
		} else {
			b, err = json.Marshal(input)
		}
		if err != nil {
			return nil, WrapError(CodeBadRequest, "Failed to encode input", err)
		}
		raw = b
	}

	r.mu.RLock()
	proc := r.procedures[path]
	globalMW := append([]MiddlewareFunc(nil), r.middlewares...)
	r.mu.RUnlock()

	if proc == nil {
		return nil, NotFound(fmt.Sprintf(`No procedure found on path %q`, path))
	}

	c := &Context{
		ctx:        ctx,
		path:       path,
		procType:   proc.procType,
		batchIndex: 0,
		rawInput:   raw,
		hasInput:   hasInput,
		superJSON:  r.useSuperJSON,
	}
	res, err := r.executeProcedure(c, proc, globalMW)
	if err != nil && len(r.errorMappers) > 0 {
		return nil, r.mapError(err)
	}
	return res, err
}

func (r *Router) serveHTTPWithBase(w http.ResponseWriter, req *http.Request, basePath string) {
	w.Header().Add("Vary", "trpc-accept, accept")
	if r.cacheControl != "" {
		w.Header().Set("Cache-Control", r.cacheControl)
	}

	if req.Method == http.MethodHead {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	if req.Method != http.MethodGet && req.Method != http.MethodPost {
		r.writeTopLevelError(w, req, "", nil, MethodNotSupported(fmt.Sprintf("Unsupported HTTP method %s", req.Method)))
		return
	}

	rawPath := extractProcedurePath(req, basePath)
	if unescaped, err := url.PathUnescape(rawPath); err == nil {
		rawPath = unescaped
	}
	rawPath = strings.TrimLeft(rawPath, "/")

	effects := NewResponseEffects()
	for _, hook := range r.requestHooks {
		nextCtx, hookErr := hook(req.Context(), req, effects)
		if nextCtx != nil {
			req = req.WithContext(nextCtx)
		}
		if hookErr != nil {
			r.writeTopLevelError(w, req, rawPath, effects, r.mapError(hookErr))
			return
		}
	}

	query := req.URL.Query()
	isBatch := query.Get("batch") == "1"
	isStream := wantsJSONL(req.Header)

	if isBatch && !r.allowBatching {
		r.writeTopLevelError(w, req, rawPath, effects, BadRequest("Batching is not enabled on the server"))
		return
	}
	if isStream && !isBatch {
		r.writeTopLevelError(w, req, rawPath, effects, BadRequest("Streaming requests must be batched (you can do a batch of 1)"))
		return
	}

	var paths []string
	if isBatch {
		paths = strings.Split(rawPath, ",")
	} else {
		paths = []string{rawPath}
	}

	if isBatch && r.maxBatchSize > 0 && len(paths) > r.maxBatchSize {
		r.writeTopLevelError(w, req, rawPath, effects, BadRequest("Batch call exceeds maximum size"))
		return
	}

	// Parse request inputs (either GET ?input=... or POST JSON body).
	inputs, err := r.parseInputs(req, query, isBatch, len(paths))
	if err != nil {
		r.writeTopLevelError(w, req, rawPath, effects, r.mapError(err))
		return
	}

	// Resolve procedures and validate no mixed query/mutation types in a batch.
	r.mu.RLock()
	globalMW := append([]MiddlewareFunc(nil), r.middlewares...)
	procs := make([]*procedure, len(paths))
	seenTypes := make(map[ProcedureType]bool, 2)
	for i, p := range paths {
		proc := r.procedures[p]
		procs[i] = proc
		if proc != nil {
			seenTypes[proc.procType] = true
		}
	}
	r.mu.RUnlock()

	if len(seenTypes) > 1 {
		r.writeTopLevelError(w, req, rawPath, effects, BadRequest("Cannot mix procedure types in call: query, mutation"))
		return
	}

	// Streaming JSONL batch response (`unstable_httpBatchStreamLink` / `httpBatchStreamLink`).
	if isStream {
		r.serveJSONLStream(w, req, paths, procs, inputs, globalMW, effects)
		return
	}

	// Standard JSON response (single or batch).
	r.serveStandardJSON(w, req, isBatch, paths, procs, inputs, globalMW, effects)
}

func extractProcedurePath(req *http.Request, basePath string) string {
	// Prefer Laravel / Go 1.22 ServeMux wildcard param if present.
	if pv := req.PathValue("path"); pv != "" {
		return pv
	}
	p := req.URL.Path
	if basePath != "" {
		if strings.HasPrefix(p, basePath+"/") {
			return strings.TrimPrefix(p, basePath+"/")
		}
		if p == basePath {
			return ""
		}
	}
	// Fallback: if mounted under /api/trpc/... without explicit basePath
	if idx := strings.Index(p, "/api/trpc/"); idx >= 0 {
		return p[idx+len("/api/trpc/"):]
	}
	return strings.TrimLeft(p, "/")
}

func wantsJSONL(h http.Header) bool {
	if ta := strings.TrimSpace(h.Get("trpc-accept")); ta != "" {
		return strings.EqualFold(ta, "application/jsonl")
	}
	if accept := h.Get("Accept"); accept != "" {
		for _, part := range strings.Split(accept, ",") {
			// Strip optional quality params like ";q=0.9"
			media := strings.TrimSpace(strings.SplitN(part, ";", 2)[0])
			if strings.EqualFold(media, "application/jsonl") {
				return true
			}
		}
	}
	return false
}

type parsedInput struct {
	raw     json.RawMessage
	present bool
}

func (r *Router) parseInputs(req *http.Request, query url.Values, isBatch bool, count int) ([]parsedInput, error) {
	result := make([]parsedInput, count)

	var bodyBytes []byte
	if req.Method == http.MethodGet {
		rawInput := query.Get("input")
		if rawInput == "" {
			return result, nil
		}
		bodyBytes = []byte(rawInput)
	} else {
		// POST request: require an explicit application/json media type (including empty-body
		// calls) to prevent browser simple-request / headerless-Blob CSRF bypasses.
		rawCT := strings.TrimSpace(req.Header.Get("Content-Type"))
		mediaType, _, parseErr := mime.ParseMediaType(rawCT)
		if parseErr != nil || !strings.EqualFold(mediaType, "application/json") {
			return nil, NewError(CodeUnsupportedMediaType, fmt.Sprintf(`Unsupported content-type %q`, req.Header.Get("Content-Type")))
		}
		if req.Body == nil {
			return result, nil
		}
		limit := r.maxBodyBytes
		if limit <= 0 {
			limit = 4 << 20
		}
		limited := io.LimitReader(req.Body, limit+1)
		var err error
		bodyBytes, err = io.ReadAll(limited)
		if err != nil {
			return nil, WrapError(CodeBadRequest, "Failed to read request body", err)
		}
		if int64(len(bodyBytes)) > limit {
			return nil, NewError(CodePayloadTooLarge, "Request body exceeds maximum allowed size")
		}
		bodyBytes = bytes.TrimSpace(bodyBytes)
		if len(bodyBytes) == 0 {
			return result, nil
		}
	}

	if !isBatch {
		if !json.Valid(bodyBytes) {
			return nil, NewError(CodeParseError, "Invalid JSON in input")
		}
		result[0] = parsedInput{raw: json.RawMessage(bodyBytes), present: true}
		return result, nil
	}

	// Batch call: input MUST be a JSON object keyed by string index ("0", "1", ...).
	var batchMap map[string]json.RawMessage
	if err := json.Unmarshal(bodyBytes, &batchMap); err != nil {
		// Distinguish invalid JSON from non-object JSON (e.g. array/string)
		if !json.Valid(bodyBytes) {
			return nil, NewError(CodeParseError, "Invalid JSON in batch input")
		}
		return nil, BadRequest(`"input" needs to be an object when doing a batch call`)
	}
	if batchMap == nil {
		return nil, BadRequest(`"input" needs to be an object when doing a batch call`)
	}
	for i := 0; i < count; i++ {
		if raw, ok := batchMap[strconv.Itoa(i)]; ok {
			result[i] = parsedInput{raw: raw, present: true}
		}
	}
	return result, nil
}

func (r *Router) executeCall(
	req *http.Request,
	path string,
	proc *procedure,
	in parsedInput,
	batchIndex int,
	globalMW []MiddlewareFunc,
	effects *ResponseEffects,
) (any, *Error) {
	if proc == nil {
		err := NotFound(fmt.Sprintf(`No procedure found on path %q`, path))
		r.notifyError(req.Context(), path, err)
		return nil, err
	}
	if !r.methodAllowed(req.Method, proc.procType) {
		err := MethodNotSupported(fmt.Sprintf(`Unsupported %s-request to %s procedure at path %q`, req.Method, proc.procType, path))
		r.notifyError(req.Context(), path, err)
		return nil, err
	}

	var onDropped func(c *Context, op, name string)
	if effects == nil && req != nil {
		onDropped = func(ctx *Context, op, name string) {
			r.notifyError(ctx.Context(), path, InternalError(
				fmt.Sprintf("%s(%q) ignored: streaming response headers already committed", op, name),
			))
		}
	}

	c := &Context{
		ctx:        req.Context(),
		req:        req,
		path:       path,
		procType:   proc.procType,
		batchIndex: batchIndex,
		rawInput:   in.raw,
		hasInput:   in.present,
		superJSON:  r.useSuperJSON,
		effects:    effects,
		onDropped:  onDropped,
	}

	res, err := r.executeProcedure(c, proc, globalMW)
	if err != nil {
		te := r.mapError(err)
		r.notifyError(c.Context(), path, te)
		return nil, te
	}
	return res, nil
}

func (r *Router) executeProcedure(c *Context, proc *procedure, globalMW []MiddlewareFunc) (res any, err error) {
	defer func() {
		if rec := recover(); rec != nil {
			cause, ok := rec.(error)
			if !ok {
				cause = fmt.Errorf("%v", rec)
			}
			err = InternalError(
				"Internal server error",
				fmt.Errorf("panic in procedure %s: %w\n%s", proc.path, cause, debug.Stack()),
			)
		}
	}()

	h := proc.handler
	for i := len(proc.middlewares) - 1; i >= 0; i-- {
		h = proc.middlewares[i](h)
	}
	for i := len(globalMW) - 1; i >= 0; i-- {
		h = globalMW[i](h)
	}
	return h(c)
}

func (r *Router) methodAllowed(method string, procType ProcedureType) bool {
	switch procType {
	case ProcedureQuery:
		if method == http.MethodGet {
			return true
		}
		return r.allowMethodOverride && method == http.MethodPost
	case ProcedureMutation:
		return method == http.MethodPost
	default:
		return false
	}
}

func (r *Router) mapError(err error) *Error {
	if err == nil {
		return nil
	}
	if len(r.errorMappers) == 0 {
		return AsError(err)
	}
	return NewErrorMapper(r.errorMappers...).MapError(err)
}

func (r *Router) formatError(ctx context.Context, err *Error, path string) ErrorShape {
	shape := buildErrorShape(err, path)
	if r.errorDataFormatter != nil {
		if updated := r.errorDataFormatter(ctx, err, path, shape.Data); updated != nil {
			if _, ok := updated["code"]; !ok {
				updated["code"] = shape.Data["code"]
			}
			if _, ok := updated["httpStatus"]; !ok {
				updated["httpStatus"] = shape.Data["httpStatus"]
			}
			shape.Data = updated
		}
	}
	if r.errorFormatter != nil {
		return r.errorFormatter(err, path, shape)
	}
	return shape
}

func (r *Router) applyEffects(w http.ResponseWriter, req *http.Request, effects *ResponseEffects) {
	if effects != nil {
		effects.Apply(w, req)
	}
	for _, fn := range r.responseEffects {
		fn(w, req)
	}
}

func (r *Router) notifyError(ctx context.Context, path string, err *Error) {
	if r.onError != nil {
		r.onError(ctx, path, err)
	}
}

func (r *Router) encodeWireValue(v any) any {
	if !r.useSuperJSON {
		return v
	}
	jsonVal, meta := EncodeSuperJSON(v)
	return SuperJSONPayload{JSON: jsonVal, Meta: meta}
}

func (r *Router) writeTopLevelError(w http.ResponseWriter, req *http.Request, path string, effects *ResponseEffects, err *Error) {
	r.notifyError(req.Context(), path, err)
	shape := r.formatError(req.Context(), err, path)
	envelope := map[string]any{
		"error": r.encodeWireValue(shape),
	}
	b, mErr := json.Marshal(envelope)
	status := err.HTTPStatus()
	if mErr != nil {
		r.notifyError(req.Context(), path, InternalError("Failed to marshal error envelope", mErr))
		if r.useSuperJSON {
			b = []byte(`{"error":{"json":{"message":"Internal server error","code":-32603,"data":{"code":"INTERNAL_SERVER_ERROR","httpStatus":500}}}}`)
		} else {
			b = []byte(`{"error":{"message":"Internal server error","code":-32603,"data":{"code":"INTERNAL_SERVER_ERROR","httpStatus":500}}}`)
		}
		status = http.StatusInternalServerError
	}
	w.Header().Set("Content-Type", "application/json")
	r.applyEffects(w, req, effects)
	w.WriteHeader(status)
	_, _ = w.Write(b)
}

type callOutcome struct {
	data any
	err  *Error
}

func (r *Router) serveStandardJSON(
	w http.ResponseWriter,
	req *http.Request,
	isBatch bool,
	paths []string,
	procs []*procedure,
	inputs []parsedInput,
	globalMW []MiddlewareFunc,
	effects *ResponseEffects,
) {
	if effects == nil {
		effects = NewResponseEffects()
	}

	outcomes := make([]callOutcome, len(paths))
	if len(paths) == 1 {
		data, err := r.executeCall(req, paths[0], procs[0], inputs[0], 0, globalMW, effects)
		outcomes[0] = callOutcome{data: data, err: err}
	} else {
		var wg sync.WaitGroup
		wg.Add(len(paths))
		for i := range paths {
			go func(idx int) {
				defer wg.Done()
				data, err := r.executeCall(req, paths[idx], procs[idx], inputs[idx], idx, globalMW, effects)
				outcomes[idx] = callOutcome{data: data, err: err}
			}(i)
		}
		wg.Wait()
	}

	for _, hook := range r.postResponseHooks {
		hook(req.Context(), req, effects)
	}

	items := make([]map[string]any, len(outcomes))
	statusSet := make(map[int]struct{}, len(outcomes))
	lastStatus := http.StatusOK

	for i, out := range outcomes {
		if out.err != nil {
			shape := r.formatError(req.Context(), out.err, paths[i])
			items[i] = map[string]any{
				"error": r.encodeWireValue(shape),
			}
			st := out.err.HTTPStatus()
			statusSet[st] = struct{}{}
			lastStatus = st
		} else {
			items[i] = map[string]any{
				"result": map[string]any{
					"data": r.encodeWireValue(out.data),
				},
			}
			statusSet[http.StatusOK] = struct{}{}
			lastStatus = http.StatusOK
		}
	}

	httpStatus := lastStatus
	if len(statusSet) > 1 {
		httpStatus = http.StatusMultiStatus // 207, exact match with @trpc/server getHTTPStatusCode
	}

	var payload any
	if isBatch {
		payload = items
	} else {
		payload = items[0]
	}
	body, err := json.Marshal(payload)
	if err != nil {
		r.writeTopLevelError(w, req, "", effects, InternalError("Failed to marshal tRPC response", err))
		return
	}
	w.Header().Set("Content-Type", "application/json")
	r.applyEffects(w, req, effects)
	w.WriteHeader(httpStatus)
	_, _ = w.Write(body)
}

// serveJSONLStream implements the exact tRPC v11 `application/jsonl` streaming batch protocol
// consumed by `@trpc/client`'s `httpBatchStreamLink` / `unstable_httpBatchStreamLink`.
//
// Wire protocol (verified against @trpc/server v11.17.0 resolveResponse.mjs + jsonl.ts):
//   - HTTP 200 OK, Content-Type: application/json
//   - Line 1 (head): SuperJSON-encoded map {"0": [[0], [null, 0, 0]], "1": [[0], [null, 0, 1]], ...}
//     where [null, 0, idx] declares a CHUNK_VALUE_TYPE_PROMISE (0) resolved by chunk `idx`.
//   - Subsequent lines (as each procedure goroutine completes, flushed immediately):
//     SuperJSON-encoded chunk `[idx, 0, [[{"result": {"data": val}}]]]`
//     or on error: `[idx, 0, [[{"error": errorShape}]]]`
//     where `0` is PROMISE_STATUS_FULFILLED.
func (r *Router) serveJSONLStream(
	w http.ResponseWriter,
	req *http.Request,
	paths []string,
	procs []*procedure,
	inputs []parsedInput,
	globalMW []MiddlewareFunc,
	preEffects *ResponseEffects,
) {
	w.Header().Set("Content-Type", "application/json")
	r.applyEffects(w, req, preEffects)
	w.WriteHeader(http.StatusOK)

	rc := http.NewResponseController(w)

	// Build and flush the head line declaring one promise chunk per batch call.
	head := make(map[string]any, len(paths))
	for i := range paths {
		head[strconv.Itoa(i)] = []any{
			[]any{0},
			[]any{nil, 0, i},
		}
	}

	marshalLine := func(v any) ([]byte, error) {
		if r.useSuperJSON {
			return MarshalSuperJSON(v)
		}
		return json.Marshal(v)
	}

	var writeMu sync.Mutex
	writeRawLine := func(line []byte) {
		line = append(line, '\n')
		writeMu.Lock()
		defer writeMu.Unlock()
		_, _ = w.Write(line)
		_ = rc.Flush()
	}

	if headLine, err := marshalLine(head); err == nil {
		writeRawLine(headLine)
	}

	writeChunk := func(idx int, path string, v any) {
		line, err := marshalLine(v)
		if err != nil {
			te := InternalError("Failed to marshal tRPC response", err)
			r.notifyError(req.Context(), path, te)
			shape := r.formatError(req.Context(), te, path)
			fallback := []any{idx, 0, []any{[]any{map[string]any{"error": shape}}}}
			if line, err = marshalLine(fallback); err != nil {
				rawChunk := fmt.Sprintf(`[%d,0,[[{"error":{"message":"Internal server error","code":-32603,"data":{"code":"INTERNAL_SERVER_ERROR","httpStatus":500}}}]]]`, idx)
				if r.useSuperJSON {
					line = []byte(`{"json":` + rawChunk + `}`)
				} else {
					line = []byte(rawChunk)
				}
			}
		}
		writeRawLine(line)
	}

	// Execute all batch calls concurrently and stream each result line immediately upon completion.
	var wg sync.WaitGroup
	wg.Add(len(paths))
	for i := range paths {
		go func(idx int) {
			defer wg.Done()
			data, callErr := r.executeCall(req, paths[idx], procs[idx], inputs[idx], idx, globalMW, nil)
			var entry map[string]any
			if callErr != nil {
				shape := r.formatError(req.Context(), callErr, paths[idx])
				entry = map[string]any{"error": shape}
			} else {
				entry = map[string]any{
					"result": map[string]any{
						"data": data,
					},
				}
			}
			// Chunk tuple: [chunkId, PROMISE_STATUS_FULFILLED(0), [[entry]]]
			chunk := []any{
				idx,
				0,
				[]any{[]any{entry}},
			}
			writeChunk(idx, paths[idx], chunk)
		}(i)
	}
	wg.Wait()
}
