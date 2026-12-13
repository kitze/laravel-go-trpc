package trpc

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"math"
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
		w.Header().Set("Allow", "GET, POST, HEAD")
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
		media, _, err := mime.ParseMediaType(ta)
		if err != nil {
			return strings.EqualFold(ta, "application/jsonl")
		}
		return strings.EqualFold(media, "application/jsonl")
	}
	acceptValues := h.Values("Accept")
	if len(acceptValues) == 0 {
		return false
	}

	jsonlQ, jsonlIdx := -1.0, -1
	jsonQ, jsonIdx := -1.0, -1
	entryIdx := 0

	for _, headerVal := range acceptValues {
		for _, part := range strings.Split(headerVal, ",") {
			idx := entryIdx
			entryIdx++
			part = strings.TrimSpace(part)
			if part == "" {
				continue
			}
			media, params, err := mime.ParseMediaType(part)
			if err != nil {
				continue
			}
			q := 1.0
			if qStr, ok := params["q"]; ok {
				parsed, err := strconv.ParseFloat(strings.TrimSpace(qStr), 64)
				if err != nil || math.IsNaN(parsed) || parsed < 0 || parsed > 1 {
					continue
				}
				q = parsed
			}
			switch {
			case strings.EqualFold(media, "application/jsonl"):
				if q > jsonlQ {
					jsonlQ = q
					jsonlIdx = idx
				}
			case strings.EqualFold(media, "application/json"):
				if q > jsonQ {
					jsonQ = q
					jsonIdx = idx
				}
			}
		}
	}

	if jsonlQ <= 0 {
		return false
	}
	if jsonQ < 0 {
		return true
	}
	if jsonlQ != jsonQ {
		return jsonlQ > jsonQ
	}
	return jsonlIdx < jsonIdx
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
) callOutcome {
	reqCtx := req.Context()
	if proc == nil {
		err := NotFound(fmt.Sprintf(`No procedure found on path %q`, path))
		r.notifyError(reqCtx, path, err)
		return callOutcome{ctx: reqCtx, err: err}
	}
	if !r.methodAllowed(req.Method, proc.procType) {
		err := MethodNotSupported(fmt.Sprintf(`Unsupported %s-request to %s procedure at path %q`, req.Method, proc.procType, path))
		r.notifyError(reqCtx, path, err)
		return callOutcome{ctx: reqCtx, err: err}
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
		ctx:        reqCtx,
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
	callCtx := c.Context()
	if err != nil {
		te := r.mapError(err)
		r.notifyError(callCtx, path, te)
		return callOutcome{ctx: callCtx, err: te}
	}
	return callOutcome{ctx: callCtx, data: res}
}

func (r *Router) executeCallSafe(
	req *http.Request,
	path string,
	proc *procedure,
	in parsedInput,
	batchIndex int,
	globalMW []MiddlewareFunc,
	effects *ResponseEffects,
) (out callOutcome) {
	defer func() {
		if rec := recover(); rec != nil {
			cause, ok := rec.(error)
			if !ok {
				cause = fmt.Errorf("%v", rec)
			}
			out = callOutcome{
				ctx:              req.Context(),
				err:              InternalError("Internal server error", fmt.Errorf("panic in batch worker for %s: %w\n%s", path, cause, debug.Stack())),
				callbackPanicked: true,
			}
		}
	}()
	return r.executeCall(req, path, proc, in, batchIndex, globalMW, effects)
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

func (r *Router) allowHeaderForProcs(procs []*procedure) string {
	for _, proc := range procs {
		if proc == nil {
			continue
		}
		switch proc.procType {
		case ProcedureQuery:
			if r.allowMethodOverride {
				return "GET, POST, HEAD"
			}
			return "GET, HEAD"
		case ProcedureMutation:
			return "POST, HEAD"
		}
	}
	return "GET, POST, HEAD"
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
		original := shape.Data
		updated := r.errorDataFormatter(ctx, err, path, maps.Clone(original))
		if updated != nil {
			updated = maps.Clone(updated)
			if _, ok := updated["code"]; !ok {
				updated["code"] = original["code"]
			}
			if _, ok := updated["httpStatus"]; !ok {
				updated["httpStatus"] = original["httpStatus"]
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

func (r *Router) fixedStandardErrorBytes() json.RawMessage {
	if r.useSuperJSON {
		return json.RawMessage(`{"error":{"json":{"message":"Internal server error","code":-32603,"data":{"code":"INTERNAL_SERVER_ERROR","httpStatus":500}}}}`)
	}
	return json.RawMessage(`{"error":{"message":"Internal server error","code":-32603,"data":{"code":"INTERNAL_SERVER_ERROR","httpStatus":500}}}`)
}

func (r *Router) fixedJSONLErrorLine(idx int) []byte {
	rawChunk := fmt.Sprintf(`[%d,0,[[{"error":{"message":"Internal server error","code":-32603,"data":{"code":"INTERNAL_SERVER_ERROR","httpStatus":500}}}]]]`, idx)
	if r.useSuperJSON {
		return []byte(`{"json":` + rawChunk + `}`)
	}
	return []byte(rawChunk)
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
		b = r.fixedStandardErrorBytes()
		status = http.StatusInternalServerError
	}
	if status == http.StatusMethodNotAllowed && w.Header().Get("Allow") == "" {
		w.Header().Set("Allow", "GET, POST, HEAD")
	}
	w.Header().Set("Content-Type", "application/json")
	r.applyEffects(w, req, effects)
	w.WriteHeader(status)
	_, _ = w.Write(b)
}

type callOutcome struct {
	ctx              context.Context
	data             any
	err              *Error
	callbackPanicked bool
}

func (r *Router) marshalStandardItem(ctx context.Context, path string, out callOutcome) (raw json.RawMessage, status int) {
	defer func() {
		if rec := recover(); rec != nil {
			raw = r.fixedStandardErrorBytes()
			status = http.StatusInternalServerError
		}
	}()

	if out.callbackPanicked {
		return r.fixedStandardErrorBytes(), http.StatusInternalServerError
	}

	if out.err != nil {
		shape := r.formatError(ctx, out.err, path)
		b, err := json.Marshal(map[string]any{
			"error": r.encodeWireValue(shape),
		})
		if err != nil {
			r.notifyError(ctx, path, InternalError("Failed to marshal error envelope", err))
			return r.fixedStandardErrorBytes(), http.StatusInternalServerError
		}
		return json.RawMessage(b), out.err.HTTPStatus()
	}

	b, err := json.Marshal(map[string]any{
		"result": map[string]any{
			"data": r.encodeWireValue(out.data),
		},
	})
	if err != nil {
		te := InternalError("Failed to marshal tRPC response", err)
		r.notifyError(ctx, path, te)
		shape := r.formatError(ctx, te, path)
		errBytes, errMarshal := json.Marshal(map[string]any{
			"error": r.encodeWireValue(shape),
		})
		if errMarshal != nil {
			return r.fixedStandardErrorBytes(), http.StatusInternalServerError
		}
		return json.RawMessage(errBytes), http.StatusInternalServerError
	}
	return json.RawMessage(b), http.StatusOK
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
		outcomes[0] = r.executeCallSafe(req, paths[0], procs[0], inputs[0], 0, globalMW, effects)
	} else {
		var wg sync.WaitGroup
		wg.Add(len(paths))
		for i := range paths {
			go func(idx int) {
				defer wg.Done()
				outcomes[idx] = r.executeCallSafe(req, paths[idx], procs[idx], inputs[idx], idx, globalMW, effects)
			}(i)
		}
		wg.Wait()
	}

	for _, hook := range r.postResponseHooks {
		hook(req.Context(), req, effects)
	}

	rawItems := make([]json.RawMessage, len(outcomes))
	statusSet := make(map[int]struct{}, len(outcomes))
	lastStatus := http.StatusOK

	for i, out := range outcomes {
		itemCtx := out.ctx
		if itemCtx == nil {
			itemCtx = req.Context()
		}
		itemBytes, st := r.marshalStandardItem(itemCtx, paths[i], out)
		rawItems[i] = itemBytes
		statusSet[st] = struct{}{}
		lastStatus = st
	}

	httpStatus := lastStatus
	if len(statusSet) > 1 {
		httpStatus = http.StatusMultiStatus // 207, exact match with @trpc/server getHTTPStatusCode
	}

	var body []byte
	if isBatch {
		var err error
		body, err = json.Marshal(rawItems)
		if err != nil {
			r.writeTopLevelError(w, req, "", effects, InternalError("Failed to marshal tRPC response", err))
			return
		}
	} else {
		body = rawItems[0]
	}

	if httpStatus == http.StatusMethodNotAllowed {
		w.Header().Set("Allow", r.allowHeaderForProcs(procs))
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
	streamCtx, cancelStream := context.WithCancel(req.Context())
	defer cancelStream()
	streamReq := req.WithContext(streamCtx)

	w.Header().Set("Content-Type", "application/json")
	r.applyEffects(w, streamReq, preEffects)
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

	var (
		writeMu  sync.Mutex
		writeErr error
	)
	writeRawLine := func(line []byte) error {
		payload := make([]byte, len(line)+1)
		copy(payload, line)
		payload[len(line)] = '\n'

		writeMu.Lock()
		defer writeMu.Unlock()
		if writeErr != nil {
			return writeErr
		}
		if _, err := w.Write(payload); err != nil {
			writeErr = err
			cancelStream()
			return err
		}
		if err := rc.Flush(); err != nil && !errors.Is(err, http.ErrNotSupported) {
			writeErr = err
			cancelStream()
			return err
		}
		return nil
	}

	headLine, err := marshalLine(head)
	if err != nil {
		return
	}
	if err := writeRawLine(headLine); err != nil {
		return
	}

	writeChunk := func(ctx context.Context, idx int, path string, v any, written *bool) {
		line, err := marshalLine(v)
		if err != nil {
			te := InternalError("Failed to marshal tRPC response", err)
			r.notifyError(ctx, path, te)
			shape := r.formatError(ctx, te, path)
			fallback := []any{idx, 0, []any{[]any{map[string]any{"error": shape}}}}
			if line, err = marshalLine(fallback); err != nil {
				line = r.fixedJSONLErrorLine(idx)
			}
		}
		*written = true
		_ = writeRawLine(line)
	}

	// Execute all batch calls concurrently and stream each result line immediately upon completion.
	var wg sync.WaitGroup
	wg.Add(len(paths))
	for i := range paths {
		go func(idx int) {
			defer wg.Done()
			var chunkWritten bool
			defer func() {
				if rec := recover(); rec != nil {
					if !chunkWritten {
						_ = writeRawLine(r.fixedJSONLErrorLine(idx))
					}
				}
			}()

			out := r.executeCall(streamReq, paths[idx], procs[idx], inputs[idx], idx, globalMW, nil)
			itemCtx := out.ctx
			if itemCtx == nil {
				itemCtx = streamCtx
			}
			var entry map[string]any
			if out.err != nil {
				shape := r.formatError(itemCtx, out.err, paths[idx])
				entry = map[string]any{"error": shape}
			} else {
				entry = map[string]any{
					"result": map[string]any{
						"data": out.data,
					},
				}
			}
			// Chunk tuple: [chunkId, PROMISE_STATUS_FULFILLED(0), [[entry]]]
			chunk := []any{
				idx,
				0,
				[]any{[]any{entry}},
			}
			writeChunk(itemCtx, idx, paths[idx], chunk, &chunkWritten)
		}(i)
	}
	wg.Wait()
}
