package trpc_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kitze/laravel-go-trpc"
)

type failingMarshaler struct{}

func (failingMarshaler) MarshalJSON() ([]byte, error) {
	return nil, errors.New("intentional marshal failure")
}

type panickingMarshaler struct{}

func (panickingMarshaler) MarshalJSON() ([]byte, error) {
	panic("intentional marshal panic")
}

func TestAstraRegressionBatchWorkerPanicRecovery(t *testing.T) {
	t.Parallel()

	t.Run("standard batch recovers panics in onError, errorMapper, errorDataFormatter, and MarshalJSON", func(t *testing.T) {
		t.Parallel()

		// Case 1: panicking onError + healthy sibling
		r1 := trpc.NewRouter(
			trpc.WithOnError(func(_ context.Context, path string, _ *trpc.Error) {
				if path == "boom" {
					panic("onError boom")
				}
			}),
		)
		r1.Query("ok", func(_ *trpc.Context) (any, error) { return "alive", nil })
		r1.Query("boom", func(_ *trpc.Context) (any, error) { return nil, trpc.BadRequest("fail") })

		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, "/api/trpc/ok,boom?batch=1", nil)
		r1.HTTPHandler("/api/trpc").ServeHTTP(rec, req)
		if rec.Code != http.StatusMultiStatus {
			t.Fatalf("status = %d, want 207; body=%s", rec.Code, rec.Body.String())
		}
		var items []map[string]any
		if err := json.Unmarshal(rec.Body.Bytes(), &items); err != nil || len(items) != 2 {
			t.Fatalf("unmarshal = (%v, %v); body=%s", items, err, rec.Body.String())
		}
		if items[0]["result"] == nil || items[1]["error"] == nil {
			t.Fatalf("expected item 0 result and item 1 error, got %+v", items)
		}

		// Case 2: panicking errorMapper + healthy sibling
		r2 := trpc.NewRouter(
			trpc.WithErrorMapper(trpc.NewErrorMapper(func(err error) *trpc.Error {
				if err.Error() == "trigger-mapper-panic" {
					panic("mapper boom")
				}
				return nil
			})),
		)
		r2.Query("ok", func(_ *trpc.Context) (any, error) { return "still-alive", nil })
		r2.Query("boom", func(_ *trpc.Context) (any, error) { return nil, errors.New("trigger-mapper-panic") })

		rec2 := httptest.NewRecorder()
		r2.HTTPHandler("/api/trpc").ServeHTTP(rec2, httptest.NewRequest(http.MethodGet, "/api/trpc/ok,boom?batch=1", nil))
		if rec2.Code != http.StatusMultiStatus {
			t.Fatalf("mapper panic status = %d, want 207; body=%s", rec2.Code, rec2.Body.String())
		}

		// Case 3: panicking MarshalJSON + panicking errorDataFormatter + healthy sibling
		r3 := trpc.NewRouter(
			trpc.WithErrorDataFormatter(func(_ context.Context, _ *trpc.Error, path string, data map[string]any) map[string]any {
				if path == "fmtpanic" {
					panic("formatter boom")
				}
				return data
			}),
		)
		r3.Query("ok", func(_ *trpc.Context) (any, error) { return "preserved", nil })
		r3.Query("marshalpanic", func(_ *trpc.Context) (any, error) { return panickingMarshaler{}, nil })
		r3.Query("fmtpanic", func(_ *trpc.Context) (any, error) { return nil, trpc.BadRequest("bad") })

		rec3 := httptest.NewRecorder()
		r3.HTTPHandler("/api/trpc").ServeHTTP(rec3, httptest.NewRequest(http.MethodGet, "/api/trpc/ok,marshalpanic,fmtpanic?batch=1", nil))
		if rec3.Code != http.StatusMultiStatus {
			t.Fatalf("status = %d, want 207; body=%s", rec3.Code, rec3.Body.String())
		}
		var items3 []map[string]any
		if err := json.Unmarshal(rec3.Body.Bytes(), &items3); err != nil || len(items3) != 3 {
			t.Fatalf("unmarshal3 = (%v, %v); body=%s", items3, err, rec3.Body.String())
		}
		if items3[0]["result"] == nil || items3[1]["error"] == nil || items3[2]["error"] == nil {
			t.Fatalf("unexpected items3: %+v", items3)
		}
	})

	t.Run("streaming JSONL batch recovers panics in callbacks and MarshalJSON", func(t *testing.T) {
		t.Parallel()

		r := trpc.NewRouter(
			trpc.WithOnError(func(_ context.Context, path string, _ *trpc.Error) {
				if path == "onerrorpanic" {
					panic("stream onError boom")
				}
			}),
			trpc.WithErrorDataFormatter(func(_ context.Context, _ *trpc.Error, path string, data map[string]any) map[string]any {
				if path == "fmtpanic" {
					panic("stream formatter boom")
				}
				return data
			}),
		)
		r.Query("ok", func(_ *trpc.Context) (any, error) { return "stream-ok", nil })
		r.Query("onerrorpanic", func(_ *trpc.Context) (any, error) { return nil, trpc.BadRequest("err") })
		r.Query("fmtpanic", func(_ *trpc.Context) (any, error) { return nil, trpc.BadRequest("err2") })
		r.Query("marshalpanic", func(_ *trpc.Context) (any, error) { return panickingMarshaler{}, nil })

		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, "/api/trpc/ok,onerrorpanic,fmtpanic,marshalpanic?batch=1", nil)
		req.Header.Set("trpc-accept", "application/jsonl")
		r.HTTPHandler("/api/trpc").ServeHTTP(rec, req)

		lines := strings.Split(strings.TrimSpace(rec.Body.String()), "\n")
		if len(lines) != 5 { // 1 head + 4 chunks
			t.Fatalf("expected 5 JSONL lines (head + 4 chunks), got %d:\n%s", len(lines), rec.Body.String())
		}
		seenIdx := map[int]string{}
		for _, line := range lines[1:] {
			var env struct {
				JSON []any `json:"json"`
			}
			if err := json.Unmarshal([]byte(line), &env); err != nil {
				t.Fatalf("invalid chunk JSON %q: %v", line, err)
			}
			idx := int(env.JSON[0].(float64))
			seenIdx[idx] = line
		}
		if len(seenIdx) != 4 {
			t.Fatalf("expected 4 distinct chunk indices, got %v", seenIdx)
		}
		if !strings.Contains(seenIdx[0], "stream-ok") {
			t.Fatalf("chunk 0 missing stream-ok: %s", seenIdx[0])
		}
		for _, errIdx := range []int{1, 2, 3} {
			if !strings.Contains(seenIdx[errIdx], "INTERNAL_SERVER_ERROR") {
				t.Fatalf("chunk %d missing INTERNAL_SERVER_ERROR: %s", errIdx, seenIdx[errIdx])
			}
		}
	})
}

func TestAstraRegressionStandardBatchPerItemMarshalIsolation(t *testing.T) {
	t.Parallel()

	var okRuns, badRuns atomic.Int32
	r := trpc.NewRouter()
	r.Mutation("m.ok", func(_ *trpc.Context) (any, error) {
		okRuns.Add(1)
		return map[string]any{"created": true}, nil
	})
	r.Mutation("m.bad", func(_ *trpc.Context) (any, error) {
		badRuns.Add(1)
		return failingMarshaler{}, nil
	})

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/api/trpc/m.ok,m.bad?batch=1", strings.NewReader(`{}`))
	req.Header.Set("Content-Type", "application/json")
	r.HTTPHandler("/api/trpc").ServeHTTP(rec, req)

	if rec.Code != http.StatusMultiStatus {
		t.Fatalf("status = %d, want 207; body=%s", rec.Code, rec.Body.String())
	}
	if okRuns.Load() != 1 || badRuns.Load() != 1 {
		t.Fatalf("expected 1 run each, got ok=%d bad=%d", okRuns.Load(), badRuns.Load())
	}

	var items []map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &items); err != nil {
		t.Fatalf("unmarshal: %v; body=%s", err, rec.Body.String())
	}
	if len(items) != 2 {
		t.Fatalf("expected 2 ordered entries, got %d", len(items))
	}
	if items[0]["result"] == nil {
		t.Fatalf("item 0 lost successful result: %+v", items[0])
	}
	if !strings.Contains(rec.Body.String(), `"created":true`) {
		t.Fatalf("body missing preserved mutation result: %s", rec.Body.String())
	}
	if items[1]["error"] == nil {
		t.Fatalf("item 1 missing error entry: %+v", items[1])
	}
}

type failingStreamWriter struct {
	mu           sync.Mutex
	header       http.Header
	failAfter    int // fail Write on the Nth write (1-indexed; 1 fails head)
	writeCalls   int
	status       int
	buf          bytes.Buffer
	supportFlush bool
}

func (w *failingStreamWriter) Header() http.Header {
	if w.header == nil {
		w.header = make(http.Header)
	}
	return w.header
}

func (w *failingStreamWriter) WriteHeader(code int) {
	w.status = code
}

func (w *failingStreamWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.writeCalls++
	if w.failAfter > 0 && w.writeCalls >= w.failAfter {
		return 0, errors.New("broken pipe")
	}
	return w.buf.Write(p)
}

func (w *failingStreamWriter) FlushError() error {
	if !w.supportFlush {
		return http.ErrNotSupported
	}
	return nil
}

func TestAstraRegressionStreamingWriteFailureCancelsSiblings(t *testing.T) {
	t.Parallel()

	t.Run("head write failure prevents procedure execution", func(t *testing.T) {
		t.Parallel()
		var executed atomic.Int32
		r := trpc.NewRouter()
		r.Query("a", func(_ *trpc.Context) (any, error) {
			executed.Add(1)
			return "a", nil
		})
		fw := &failingStreamWriter{failAfter: 1, supportFlush: true}
		req := httptest.NewRequest(http.MethodGet, "/api/trpc/a?batch=1", nil)
		req.Header.Set("trpc-accept", "application/jsonl")
		r.HTTPHandler("/api/trpc").ServeHTTP(fw, req)
		if executed.Load() != 0 {
			t.Fatalf("expected 0 executions on head write failure, got %d", executed.Load())
		}
	})

	t.Run("midstream write failure cancels cooperative sibling and suppresses subsequent writes", func(t *testing.T) {
		t.Parallel()
		siblingCanceled := make(chan struct{})
		r := trpc.NewRouter()
		r.Query("fast", func(_ *trpc.Context) (any, error) {
			return "done", nil
		})
		r.Query("slow", func(c *trpc.Context) (any, error) {
			select {
			case <-c.Context().Done():
				close(siblingCanceled)
				return nil, c.Context().Err()
			case <-time.After(3 * time.Second):
				return "timed-out", nil
			}
		})

		// Write 1 = head succeeds, Write 2 = fast chunk fails -> cancels slow sibling!
		fw := &failingStreamWriter{failAfter: 2, supportFlush: true}
		req := httptest.NewRequest(http.MethodGet, "/api/trpc/fast,slow?batch=1", nil)
		req.Header.Set("trpc-accept", "application/jsonl")
		r.HTTPHandler("/api/trpc").ServeHTTP(fw, req)

		select {
		case <-siblingCanceled:
		case <-time.After(2 * time.Second):
			t.Fatalf("slow sibling context was not canceled after midstream write failure")
		}
		if fw.writeCalls != 2 {
			t.Fatalf("expected subsequent writes suppressed after failure (writeCalls=2), got %d", fw.writeCalls)
		}
	})

	t.Run("ErrNotSupported flush still streams buffered responses", func(t *testing.T) {
		t.Parallel()
		r := trpc.NewRouter()
		r.Query("a", func(_ *trpc.Context) (any, error) { return "buffered-ok", nil })
		fw := &failingStreamWriter{failAfter: 0, supportFlush: false}
		req := httptest.NewRequest(http.MethodGet, "/api/trpc/a?batch=1", nil)
		req.Header.Set("trpc-accept", "application/jsonl")
		r.HTTPHandler("/api/trpc").ServeHTTP(fw, req)
		if !strings.Contains(fw.buf.String(), "buffered-ok") {
			t.Fatalf("expected buffered-ok in output, got: %s", fw.buf.String())
		}
	})
}

type failingTextKey struct{ id int }

func (failingTextKey) MarshalText() ([]byte, error) {
	return nil, errors.New("key marshal failed")
}

type intTextKey int

func (k intTextKey) MarshalText() ([]byte, error) {
	return []byte(fmt.Sprintf("k_%d", int(k))), nil
}

type collidingTextKey int

func (collidingTextKey) MarshalText() ([]byte, error) {
	return []byte("same"), nil
}

type unsupportedKey struct{ A int }

func TestAstraRegressionSuperJSONMapKeySerialization(t *testing.T) {
	t.Parallel()

	// Integer-based key implementing TextMarshaler uses MarshalText, matching encoding/json.
	b, err := trpc.MarshalSuperJSON(map[intTextKey]string{7: "seven"})
	if err != nil {
		t.Fatalf("MarshalSuperJSON(intTextKey): %v", err)
	}
	if !strings.Contains(string(b), `"k_7":"seven"`) {
		t.Fatalf("expected TextMarshaler key k_7, got %s", b)
	}

	// Failing TextMarshaler key returns error.
	if _, err := trpc.MarshalSuperJSON(map[failingTextKey]int{{1}: 10}); err == nil {
		t.Fatalf("expected error for failing TextMarshaler map key")
	}

	// Unsupported key type returns error.
	if _, err := trpc.MarshalSuperJSON(map[unsupportedKey]int{{A: 1}: 10}); err == nil {
		t.Fatalf("expected error for unsupported struct map key")
	}

	// Duplicate serialized keys return error instead of silently losing entries.
	if _, err := trpc.MarshalSuperJSON(map[collidingTextKey]int{1: 10, 2: 20}); err == nil {
		t.Fatalf("expected error for duplicate serialized map keys")
	}
}

func TestAstraRegressionSuperJSONDiamondEmbeddedStructFields(t *testing.T) {
	t.Parallel()

	type Leaf struct {
		ID   int
		Name string
	}
	type Left struct{ Leaf }
	type Right struct{ Leaf }
	type Result struct {
		Left
		Right
		Own string
	}

	val := Result{
		Left:  Left{Leaf: Leaf{ID: 1, Name: "left"}},
		Right: Right{Leaf: Leaf{ID: 2, Name: "right"}},
		Own:   "top",
	}

	stdBytes, err := json.Marshal(val)
	if err != nil {
		t.Fatalf("json.Marshal: %v", err)
	}
	sjBytes, err := trpc.MarshalSuperJSON(val)
	if err != nil {
		t.Fatalf("MarshalSuperJSON: %v", err)
	}
	var env struct {
		JSON json.RawMessage `json:"json"`
	}
	if err := json.Unmarshal(sjBytes, &env); err != nil {
		t.Fatalf("unmarshal envelope: %v", err)
	}
	if string(env.JSON) != string(stdBytes) {
		t.Fatalf("diamond embed mismatch:\nsuperjson: %s\nstd json : %s", env.JSON, stdBytes)
	}
}

func TestAstraRegressionSuperJSONNumberPreservation(t *testing.T) {
	t.Parallel()

	// Round-trip 1e400 via DecodeSuperJSON -> MarshalSuperJSON must stay a JSON number, not a string.
	raw := []byte(`{"json":{"ordinary":12.5,"bigInt":9223372036854775807,"huge":1e400}}`)
	decoded, err := trpc.DecodeSuperJSON(raw)
	if err != nil {
		t.Fatalf("DecodeSuperJSON: %v", err)
	}
	reencoded, err := trpc.MarshalSuperJSON(decoded)
	if err != nil {
		t.Fatalf("MarshalSuperJSON: %v", err)
	}
	if strings.Contains(string(reencoded), `"1e400"`) {
		t.Fatalf("json.Number 1e400 was turned into a quoted string: %s", reencoded)
	}
	if !strings.Contains(string(reencoded), `"huge":1e400`) {
		t.Fatalf("expected unquoted numeric token 1e400, got: %s", reencoded)
	}

	// ,string tag on json.Number matches encoding/json.
	type NumHolder struct {
		N   json.Number `json:"n"`
		Str json.Number `json:"str,string"`
	}
	h := NumHolder{N: json.Number("123.45"), Str: json.Number("678.9")}
	stdB, err := json.Marshal(h)
	if err != nil {
		t.Fatalf("json.Marshal NumHolder: %v", err)
	}
	sjB, err := trpc.MarshalSuperJSON(h)
	if err != nil {
		t.Fatalf("MarshalSuperJSON NumHolder: %v", err)
	}
	var env struct {
		JSON json.RawMessage `json:"json"`
	}
	_ = json.Unmarshal(sjB, &env)
	if string(env.JSON) != string(stdB) {
		t.Fatalf("NumHolder mismatch:\nsuperjson: %s\nstd json : %s", env.JSON, stdB)
	}
}

func TestAstraRegressionErrorFormatterPreservesProcedureContextAndWireFields(t *testing.T) {
	t.Parallel()

	type traceKey struct{}

	// 1. Per-call context values set via c.SetContext reach WithErrorDataFormatter in both standard & JSONL batches.
	r := trpc.NewRouter(
		trpc.WithErrorDataFormatter(func(ctx context.Context, _ *trpc.Error, _ string, data map[string]any) map[string]any {
			if tid, ok := ctx.Value(traceKey{}).(string); ok {
				data["traceId"] = tid
			}
			return data
		}),
	)
	r.Use(func(next trpc.HandlerFunc) trpc.HandlerFunc {
		return func(c *trpc.Context) (any, error) {
			c.SetContext(context.WithValue(c.Context(), traceKey{}, "trace-"+c.Path()))
			return next(c)
		}
	})
	r.Query("p1", func(_ *trpc.Context) (any, error) { return nil, trpc.BadRequest("e1") })
	r.Query("p2", func(_ *trpc.Context) (any, error) { return nil, trpc.Unauthorized("e2") })

	// Standard batch
	recStd := httptest.NewRecorder()
	r.HTTPHandler("/api/trpc").ServeHTTP(recStd, httptest.NewRequest(http.MethodGet, "/api/trpc/p1,p2?batch=1", nil))
	if !strings.Contains(recStd.Body.String(), `"traceId":"trace-p1"`) || !strings.Contains(recStd.Body.String(), `"traceId":"trace-p2"`) {
		t.Fatalf("standard batch missing per-call traceId: %s", recStd.Body.String())
	}

	// JSONL stream batch
	recStream := httptest.NewRecorder()
	sReq := httptest.NewRequest(http.MethodGet, "/api/trpc/p1,p2?batch=1", nil)
	sReq.Header.Set("trpc-accept", "application/jsonl")
	r.HTTPHandler("/api/trpc").ServeHTTP(recStream, sReq)
	if !strings.Contains(recStream.Body.String(), `"traceId":"trace-p1"`) || !strings.Contains(recStream.Body.String(), `"traceId":"trace-p2"`) {
		t.Fatalf("JSONL batch missing per-call traceId: %s", recStream.Body.String())
	}

	// 2. errorDataFormatter cannot wipe mandatory code/httpStatus or mutate when returning nil.
	cases := []struct {
		name string
		fn   trpc.ErrorDataFormatter
	}{
		{
			name: "in-place delete",
			fn: func(_ context.Context, _ *trpc.Error, _ string, data map[string]any) map[string]any {
				delete(data, "code")
				delete(data, "httpStatus")
				data["extra"] = "kept"
				return data
			},
		},
		{
			name: "mutate then return nil",
			fn: func(_ context.Context, _ *trpc.Error, _ string, data map[string]any) map[string]any {
				delete(data, "code")
				data["mutated"] = true
				return nil
			},
		},
		{
			name: "new map missing mandatory fields",
			fn: func(_ context.Context, _ *trpc.Error, _ string, _ map[string]any) map[string]any {
				return map[string]any{"custom": 1}
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			rf := trpc.NewRouter(trpc.WithErrorDataFormatter(tc.fn))
			rf.Query("fail", func(_ *trpc.Context) (any, error) { return nil, trpc.Forbidden("denied") })
			rec := httptest.NewRecorder()
			rf.HTTPHandler("/api/trpc").ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/trpc/fail", nil))
			body := rec.Body.String()
			if !strings.Contains(body, `"code":"FORBIDDEN"`) || !strings.Contains(body, `"httpStatus":403`) {
				t.Fatalf("%s lost mandatory wire fields: %s", tc.name, body)
			}
			if tc.name == "mutate then return nil" && strings.Contains(body, `"mutated":true`) {
				t.Fatalf("returning nil should not retain in-place mutation: %s", body)
			}
		})
	}
}

func TestAstraRegressionEffectsResponseWriterFlushError(t *testing.T) {
	t.Parallel()

	rec := httptest.NewRecorder()
	effects := trpc.NewResponseEffects()
	effects.SetHeader("X-Queued", "applied-before-flush")
	effects.SetCookie(&http.Cookie{Name: "sid", Value: "abc", Path: "/"})

	ew := &trpc.EffectsResponseWriter{
		ResponseWriter: rec,
		Effects:        effects,
		Request:        httptest.NewRequest(http.MethodGet, "/", nil),
	}

	if err := http.NewResponseController(ew).Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	res := rec.Result()
	if got := res.Header.Get("X-Queued"); got != "applied-before-flush" {
		t.Fatalf("X-Queued header = %q, want applied-before-flush", got)
	}
	if len(res.Cookies()) != 1 || res.Cookies()[0].Name != "sid" {
		t.Fatalf("expected sid cookie committed before flush, got %+v", res.Cookies())
	}
}

func TestAstraRegressionTypedRegExpTrailingJSONMetaOmitZeroAndNegZero(t *testing.T) {
	t.Parallel()

	// 1. Typed RegExp round-trip (root, nested struct, escaped slashes, Router.Call, malformed error).
	origRE := trpc.RegExp{Source: `a\/b\/c[0-9]+`, Flags: "gim"}
	rawRE, err := trpc.MarshalSuperJSON(origRE)
	if err != nil {
		t.Fatalf("MarshalSuperJSON(RegExp): %v", err)
	}
	var gotRE trpc.RegExp
	if err := trpc.UnmarshalSuperJSON(rawRE, &gotRE); err != nil {
		t.Fatalf("UnmarshalSuperJSON(RegExp): %v", err)
	}
	if gotRE != origRE {
		t.Fatalf("RegExp round-trip = %+v, want %+v", gotRE, origRE)
	}

	type FilterInput struct {
		Pattern trpc.RegExp `json:"pattern"`
	}
	r := trpc.NewRouter()
	trpc.QueryTyped(r, "regex.echo", func(_ *trpc.Context, in FilterInput) (FilterInput, error) {
		return in, nil
	})
	res, err := r.Call(context.Background(), "regex.echo", FilterInput{Pattern: origRE})
	if err != nil {
		t.Fatalf("Router.Call regex.echo: %v", err)
	}
	if res.(FilterInput).Pattern != origRE {
		t.Fatalf("Router.Call RegExp = %+v, want %+v", res, origRE)
	}
	if _, err := trpc.DecodeSuperJSON([]byte(`{"json":"not-a-regex","meta":{"values":["regexp"],"v":1}}`)); err == nil {
		t.Fatalf("expected error for malformed superjson regexp")
	}

	// 2. Trailing JSON documents rejected by DecodeSuperJSON and UnmarshalSuperJSON.
	for _, bad := range []string{`{"json":1}{"json":2}`, `{"json":1} trailing`, `123 456`} {
		if _, err := trpc.DecodeSuperJSON([]byte(bad)); err == nil {
			t.Fatalf("DecodeSuperJSON(%q) should fail on trailing data", bad)
		}
		var dst any
		if err := trpc.UnmarshalSuperJSON([]byte(bad), &dst); err == nil {
			t.Fatalf("UnmarshalSuperJSON(%q) should fail on trailing data", bad)
		}
	}
	// Legal trailing whitespace is accepted.
	if v, err := trpc.DecodeSuperJSON([]byte("{\"json\":42} \n\t ")); err != nil || v != int64(42) {
		t.Fatalf("DecodeSuperJSON with trailing whitespace = (%v, %v)", v, err)
	}
	var num int
	if err := trpc.UnmarshalSuperJSON([]byte("{\"json\":42} \n\t "), &num); err != nil || num != 42 {
		t.Fatalf("UnmarshalSuperJSON with trailing whitespace = (%d, %v)", num, err)
	}

	// 3. Ordinary containers return meta == nil.
	type PlainStruct struct {
		A int
		B string
		C []int
		D map[string]bool
	}
	for _, plainVal := range []any{
		map[string]any{"a": 1, "b": "x"},
		[]int{1, 2, 3},
		[2]string{"x", "y"},
		PlainStruct{A: 1, B: "hi", C: []int{1}, D: map[string]bool{"ok": true}},
	} {
		_, meta := trpc.EncodeSuperJSON(plainVal)
		if meta != nil {
			t.Fatalf("EncodeSuperJSON(%T) returned non-nil meta: %+v", plainVal, meta)
		}
		b, err := trpc.MarshalSuperJSON(plainVal)
		if err != nil {
			t.Fatalf("MarshalSuperJSON(%T): %v", plainVal, err)
		}
		if strings.Contains(string(b), `"meta"`) {
			t.Fatalf("MarshalSuperJSON(%T) emitted unexpected meta: %s", plainVal, b)
		}
	}

	// 4. omitzero honors custom IsZero() methods matching encoding/json.
	type DomainInt int
	// defined below as package-level types (customZeroVal, customZeroPtr)
	zStruct := customOmitZeroStruct{
		ValZero:    customZeroVal(-1),
		ValNonZero: customZeroVal(5),
		PtrZero:    customZeroPtr(-1),
		PtrNonZero: customZeroPtr(5),
		NilPtr:     nil,
	}
	stdZ, err := json.Marshal(zStruct)
	if err != nil {
		t.Fatalf("json.Marshal omitzero: %v", err)
	}
	sjZ, err := trpc.MarshalSuperJSON(zStruct)
	if err != nil {
		t.Fatalf("MarshalSuperJSON omitzero: %v", err)
	}
	var envZ struct {
		JSON json.RawMessage `json:"json"`
	}
	_ = json.Unmarshal(sjZ, &envZ)
	var stdMap, sjMap map[string]any
	if err := json.Unmarshal(stdZ, &stdMap); err != nil {
		t.Fatalf("unmarshal stdZ: %v", err)
	}
	if err := json.Unmarshal(envZ.JSON, &sjMap); err != nil {
		t.Fatalf("unmarshal sjZ: %v", err)
	}
	if len(stdMap) != len(sjMap) || stdMap["valNonZero"] != sjMap["valNonZero"] || stdMap["ptrNonZero"] != sjMap["ptrNonZero"] {
		t.Fatalf("omitzero custom IsZero mismatch:\nsuperjson: %s\nstd json : %s", envZ.JSON, stdZ)
	}
	if _, ok := sjMap["valZero"]; ok {
		t.Fatalf("valZero should be omitted: %s", envZ.JSON)
	}
	if _, ok := sjMap["ptrZero"]; ok {
		t.Fatalf("ptrZero should be omitted: %s", envZ.JSON)
	}
	if _, ok := sjMap["nilPtr"]; ok {
		t.Fatalf("nilPtr should be omitted: %s", envZ.JSON)
	}
	_ = DomainInt(0)

	// 5. Typed negative-zero sign preserved through MarshalSuperJSON -> UnmarshalSuperJSON.
	negZeroBytes, err := trpc.MarshalSuperJSON(math.Copysign(0, -1))
	if err != nil {
		t.Fatalf("MarshalSuperJSON(-0): %v", err)
	}
	var gotF float64
	if err := trpc.UnmarshalSuperJSON(negZeroBytes, &gotF); err != nil {
		t.Fatalf("UnmarshalSuperJSON(-0): %v", err)
	}
	if gotF != 0 || !math.Signbit(gotF) {
		t.Fatalf("negative zero lost sign bit: got %v (signbit=%v)", gotF, math.Signbit(gotF))
	}
}

type customZeroVal int

func (c customZeroVal) IsZero() bool { return c == -1 }

type customZeroPtr int

func (c *customZeroPtr) IsZero() bool { return c == nil || *c == -1 }

type customOmitZeroStruct struct {
	ValZero    customZeroVal  `json:"valZero,omitzero"`
	ValNonZero customZeroVal  `json:"valNonZero,omitzero"`
	PtrZero    customZeroPtr  `json:"ptrZero,omitzero"`
	PtrNonZero customZeroPtr  `json:"ptrNonZero,omitzero"`
	NilPtr     *customZeroPtr `json:"nilPtr,omitzero"`
}

func TestAstraRegressionAcceptNegotiationAnd405AllowHeader(t *testing.T) {
	t.Parallel()

	r := trpc.NewRouter(trpc.WithAllowMethodOverride(false))
	r.Query("q", func(_ *trpc.Context) (any, error) { return "ok", nil })
	r.Mutation("m", func(_ *trpc.Context) (any, error) { return "mut", nil })

	// 1. Accept quality negotiation.
	acceptCases := []struct {
		name       string
		path       string
		accept     string
		trpcAccept string
		wantStatus int
		wantJSONL  bool
	}{
		{
			name:       "q=0 disables jsonl on non-batch",
			path:       "/api/trpc/q",
			accept:     "application/json, application/jsonl;q=0",
			wantStatus: http.StatusOK,
			wantJSONL:  false,
		},
		{
			name:       "q=0 disables jsonl on batch",
			path:       "/api/trpc/q?batch=1",
			accept:     "application/json, application/jsonl;q=0",
			wantStatus: http.StatusOK,
			wantJSONL:  false,
		},
		{
			name:       "higher json q prefers standard json",
			path:       "/api/trpc/q?batch=1",
			accept:     "application/jsonl;q=0.5, application/json;q=0.9",
			wantStatus: http.StatusOK,
			wantJSONL:  false,
		},
		{
			name:       "higher jsonl q selects jsonl stream",
			path:       "/api/trpc/q?batch=1",
			accept:     "application/json;q=0.5, application/jsonl;q=0.9",
			wantStatus: http.StatusOK,
			wantJSONL:  true,
		},
		{
			name:       "trpc-accept override selects jsonl even with json Accept",
			path:       "/api/trpc/q?batch=1",
			accept:     "application/json, application/jsonl;q=0",
			trpcAccept: "application/jsonl",
			wantStatus: http.StatusOK,
			wantJSONL:  true,
		},
	}

	for _, tc := range acceptCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			rec := httptest.NewRecorder()
			req := httptest.NewRequest(http.MethodGet, tc.path, nil)
			if tc.accept != "" {
				req.Header.Set("Accept", tc.accept)
			}
			if tc.trpcAccept != "" {
				req.Header.Set("trpc-accept", tc.trpcAccept)
			}
			r.HTTPHandler("/api/trpc").ServeHTTP(rec, req)
			if rec.Code != tc.wantStatus {
				t.Fatalf("status = %d, want %d; body=%s", rec.Code, tc.wantStatus, rec.Body.String())
			}
			isJSONLResp := strings.Contains(rec.Body.String(), "\n")
			if isJSONLResp != tc.wantJSONL {
				t.Fatalf("isJSONL = %v, want %v; body=%s", isJSONLResp, tc.wantJSONL, rec.Body.String())
			}
		})
	}

	// 2. HTTP 405 responses include RFC 9110 Allow header.
	// PUT (unsupported method) -> Allow: GET, POST, HEAD
	recPut := httptest.NewRecorder()
	r.HTTPHandler("/api/trpc").ServeHTTP(recPut, httptest.NewRequest(http.MethodPut, "/api/trpc/q", nil))
	if recPut.Code != http.StatusMethodNotAllowed || recPut.Header().Get("Allow") != "GET, POST, HEAD" {
		t.Fatalf("PUT 405 = (%d, Allow=%q), want (405, 'GET, POST, HEAD')", recPut.Code, recPut.Header().Get("Allow"))
	}

	// GET on mutation -> Allow: POST, HEAD
	recGetMut := httptest.NewRecorder()
	r.HTTPHandler("/api/trpc").ServeHTTP(recGetMut, httptest.NewRequest(http.MethodGet, "/api/trpc/m", nil))
	if recGetMut.Code != http.StatusMethodNotAllowed || recGetMut.Header().Get("Allow") != "POST, HEAD" {
		t.Fatalf("GET mutation 405 = (%d, Allow=%q), want (405, 'POST, HEAD')", recGetMut.Code, recGetMut.Header().Get("Allow"))
	}

	// POST on query with method override disabled -> Allow: GET, HEAD
	recPostQ := httptest.NewRecorder()
	postQReq := httptest.NewRequest(http.MethodPost, "/api/trpc/q", strings.NewReader(`{}`))
	postQReq.Header.Set("Content-Type", "application/json")
	r.HTTPHandler("/api/trpc").ServeHTTP(recPostQ, postQReq)
	if recPostQ.Code != http.StatusMethodNotAllowed || recPostQ.Header().Get("Allow") != "GET, HEAD" {
		t.Fatalf("POST query 405 = (%d, Allow=%q), want (405, 'GET, HEAD')", recPostQ.Code, recPostQ.Header().Get("Allow"))
	}

	// Mixed-status batch (405 + 404 => 207) must NOT set Allow header.
	recMix := httptest.NewRecorder()
	r.HTTPHandler("/api/trpc").ServeHTTP(recMix, httptest.NewRequest(http.MethodGet, "/api/trpc/m,missing?batch=1", nil))
	if recMix.Code != http.StatusMultiStatus {
		t.Fatalf("mixed status = %d, want 207", recMix.Code)
	}
	if allow := recMix.Header().Get("Allow"); allow != "" {
		t.Fatalf("mixed 207 batch should not set Allow header, got %q", allow)
	}
}
