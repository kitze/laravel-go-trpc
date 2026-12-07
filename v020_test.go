package trpc_test

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/kitze/laravel-go-trpc"
)

type domainNamedErr struct {
	name string
	msg  string
}

func (e *domainNamedErr) Error() string     { return e.msg }
func (e *domainNamedErr) ErrorName() string { return e.name }

type validationErr struct {
	Fields map[string][]string
}

func (e *validationErr) Error() string { return "validation failed" }

type traceKey struct{}

func TestErrorNamePreservationAndErrorDataFormatter(t *testing.T) {
	t.Parallel()

	// TRPCError alias is identical to Error.
	var alias *trpc.TRPCError = trpc.Unauthorized("Login required").WithErrorName("AuthenticationError")
	if alias.ErrorName != "AuthenticationError" {
		t.Fatalf("unexpected ErrorName: %q", alias.ErrorName)
	}

	// Shared sentinel is never mutated by WithErrorName / WithCause / WithDataMap.
	sentinel := trpc.Forbidden("Denied")
	derived := sentinel.WithErrorName("AuthorizationError").WithDataMap(map[string]any{"scope": "admin"})
	if sentinel.ErrorName != "" || sentinel.Data != nil {
		t.Fatalf("sentinel mutated: %+v", sentinel)
	}
	if derived.ErrorName != "AuthorizationError" || derived.Data["scope"] != "admin" {
		t.Fatalf("derived mismatch: %+v", derived)
	}

	// ExtractErrorName works across *Error.ErrorName, Data["errorName"], NamedError, and wrapped causes.
	domErr := &domainNamedErr{name: "EmailExistsError", msg: "Already used"}
	if got := trpc.ExtractErrorName(domErr); got != "EmailExistsError" {
		t.Fatalf("ExtractErrorName(NamedError) = %q", got)
	}
	wrapped := trpc.WrapError(trpc.CodeBadRequest, "duplicate email", domErr)
	if wrapped.ErrorName != "EmailExistsError" {
		t.Fatalf("WrapError failed to preserve NamedError: %+v", wrapped)
	}
	dataNamed := trpc.BadRequest("bad").WithData("errorName", "LegacyName")
	if got := trpc.ExtractErrorName(dataNamed); got != "LegacyName" {
		t.Fatalf("ExtractErrorName(Data) = %q", got)
	}

	// WithErrorDataFormatter injects traceId from ctx and zodError from Cause,
	// and composes cleanly with WithErrorFormatter.
	r := trpc.NewRouter(
		trpc.WithBasePath("/api/trpc"),
		trpc.WithErrorDataFormatter(func(ctx context.Context, err *trpc.Error, path string, data map[string]any) map[string]any {
			out := map[string]any{}
			for k, v := range data {
				out[k] = v
			}
			if tid, ok := ctx.Value(traceKey{}).(string); ok && tid != "" {
				out["traceId"] = tid
			}
			var ve *validationErr
			if errors.As(err.Cause, &ve) {
				out["zodError"] = map[string]any{"fieldErrors": ve.Fields}
			}
			return out
		}),
		trpc.WithErrorFormatter(func(_ *trpc.Error, _ string, shape trpc.ErrorShape) trpc.ErrorShape {
			shape.Data["formatted"] = true
			return shape
		}),
	)

	r.Query("auth.me", func(c *trpc.Context) (any, error) {
		return nil, trpc.Unauthorized("Must sign in").WithErrorName("AuthenticationError")
	})
	r.Mutation("user.signup", func(c *trpc.Context) (any, error) {
		return nil, trpc.WrapError(trpc.CodeBadRequest, "Invalid form", &validationErr{
			Fields: map[string][]string{"email": {"Invalid email"}},
		}).WithErrorName("ValidationError")
	})

	// 1. Single query error carries errorName, traceId, and formatted=true.
	req := httptest.NewRequest(http.MethodGet, "/api/trpc/auth.me", nil)
	req = req.WithContext(context.WithValue(req.Context(), traceKey{}, "tr_abc"))
	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("status = %d, want 401; body=%s", rec.Code, rec.Body.String())
	}
	var env map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &env); err != nil {
		t.Fatal(err)
	}
	errObj := env["error"].(map[string]any)["json"].(map[string]any)
	data := errObj["data"].(map[string]any)
	if data["errorName"] != "AuthenticationError" || data["traceId"] != "tr_abc" || data["formatted"] != true {
		t.Fatalf("unexpected error data: %#v", data)
	}

	// 2. Mutation with Cause emits zodError + errorName.
	req2 := httptest.NewRequest(http.MethodPost, "/api/trpc/user.signup", strings.NewReader(`{}`))
	req2.Header.Set("Content-Type", "application/json")
	rec2 := httptest.NewRecorder()
	r.ServeHTTP(rec2, req2)
	if rec2.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400; body=%s", rec2.Code, rec2.Body.String())
	}
	var env2 map[string]any
	_ = json.Unmarshal(rec2.Body.Bytes(), &env2)
	data2 := env2["error"].(map[string]any)["json"].(map[string]any)["data"].(map[string]any)
	if data2["errorName"] != "ValidationError" {
		t.Fatalf("expected errorName=ValidationError, got %#v", data2)
	}
	zod, ok := data2["zodError"].(map[string]any)
	if !ok || zod["fieldErrors"] == nil {
		t.Fatalf("expected zodError.fieldErrors, got %#v", data2)
	}

	// 3. Minimal ErrorDataFormatter returning fresh map preserves required code & httpStatus.
	rMin := trpc.NewRouter(
		trpc.WithSuperJSON(false),
		trpc.WithErrorDataFormatter(func(_ context.Context, _ *trpc.Error, _ string, _ map[string]any) map[string]any {
			return map[string]any{"custom": "kept"}
		}),
	)
	rMin.Query("fail", func(c *trpc.Context) (any, error) { return nil, trpc.NotFound("nope") })
	rec3 := httptest.NewRecorder()
	rMin.HTTPHandler("/api/trpc").ServeHTTP(rec3, httptest.NewRequest(http.MethodGet, "/api/trpc/fail", nil))
	var env3 map[string]any
	_ = json.Unmarshal(rec3.Body.Bytes(), &env3)
	data3 := env3["error"].(map[string]any)["data"].(map[string]any)
	if data3["code"] != "NOT_FOUND" || data3["httpStatus"] != float64(404) || data3["custom"] != "kept" {
		t.Fatalf("required fields not preserved: %#v", data3)
	}
}

func TestErrorMapperTypedAndSentinelMapping(t *testing.T) {
	t.Parallel()

	errNoRows := errors.New("no rows in result set")
	errRateLimit := errors.New("rate limit exceeded")
	errUnmapped := errors.New("secret internal db password=xyz")

	mapper := trpc.NewErrorMapper().
		MapNamed(errNoRows, trpc.CodeNotFound, "NotFoundError", "Record not found").
		Map(errRateLimit, trpc.CodeTooManyRequests)
	trpc.MapType[*domainNamedErr](mapper, trpc.CodeBadRequest, nil)
	trpc.MapType[*validationErr](mapper, trpc.CodeUnprocessableContent, func(v *validationErr) (string, string) {
		return "Validation error", "ValidationError"
	})

	// Standalone MapError helper.
	mapped := trpc.MapError(fmt.Errorf("query user: %w", errNoRows), mapper.MapError)
	if mapped.Code != trpc.CodeNotFound || mapped.ErrorName != "NotFoundError" || mapped.Message != "Record not found" || !errors.Is(mapped, errNoRows) {
		t.Fatalf("unexpected MapError result: %+v", mapped)
	}

	// Router integration across HTTP single, batch, and in-process Call.
	var hookCauses []error
	var hookMu sync.Mutex
	r := trpc.NewRouter(
		trpc.WithSuperJSON(false),
		trpc.WithErrorMapper(mapper),
		trpc.WithErrorMapFunc(func(err error) *trpc.Error {
			if strings.Contains(err.Error(), "unique constraint") {
				return trpc.Conflict("Already exists").WithErrorName("DuplicateError").WithCause(err)
			}
			return nil
		}),
		trpc.WithOnError(func(_ context.Context, _ string, err *trpc.Error) {
			hookMu.Lock()
			hookCauses = append(hookCauses, err.Cause)
			hookMu.Unlock()
		}),
	)

	r.Query("item.get", func(c *trpc.Context) (any, error) {
		return nil, fmt.Errorf("load item: %w", errNoRows)
	})
	r.Query("user.dup", func(c *trpc.Context) (any, error) {
		return nil, errors.New("pq: unique constraint violation")
	})
	r.Query("user.named", func(c *trpc.Context) (any, error) {
		return nil, &domainNamedErr{name: "EmailExistsError", msg: "Email already registered"}
	})
	r.Query("user.valid", func(c *trpc.Context) (any, error) {
		return nil, &validationErr{Fields: map[string][]string{"name": {"required"}}}
	})
	r.Query("user.secret", func(c *trpc.Context) (any, error) {
		return nil, errUnmapped
	})
	r.Query("user.explicit", func(c *trpc.Context) (any, error) {
		// Existing *trpc.Error must pass through untouched even when Cause matches a rule.
		return nil, trpc.Forbidden("Custom forbidden").WithCause(errNoRows)
	})

	checkHTTP := func(path string, wantStatus int, wantCode, wantName, wantMsg string) {
		t.Helper()
		rec := httptest.NewRecorder()
		r.HTTPHandler("/api/trpc").ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/trpc/"+path, nil))
		if rec.Code != wantStatus {
			t.Fatalf("%s status=%d, want %d; body=%s", path, rec.Code, wantStatus, rec.Body.String())
		}
		var env map[string]any
		_ = json.Unmarshal(rec.Body.Bytes(), &env)
		errObj := env["error"].(map[string]any)
		data := errObj["data"].(map[string]any)
		if data["code"] != wantCode {
			t.Fatalf("%s code=%v, want %q", path, data["code"], wantCode)
		}
		if wantName != "" && data["errorName"] != wantName {
			t.Fatalf("%s errorName=%v, want %q", path, data["errorName"], wantName)
		}
		if wantMsg != "" && errObj["message"] != wantMsg {
			t.Fatalf("%s message=%v, want %q", path, errObj["message"], wantMsg)
		}
	}

	checkHTTP("item.get", http.StatusNotFound, "NOT_FOUND", "NotFoundError", "Record not found")
	checkHTTP("user.dup", http.StatusConflict, "CONFLICT", "DuplicateError", "Already exists")
	checkHTTP("user.named", http.StatusBadRequest, "BAD_REQUEST", "EmailExistsError", "Email already registered")
	checkHTTP("user.valid", http.StatusUnprocessableEntity, "UNPROCESSABLE_CONTENT", "ValidationError", "Validation error")
	checkHTTP("user.secret", http.StatusInternalServerError, "INTERNAL_SERVER_ERROR", "", "Internal server error")
	checkHTTP("user.explicit", http.StatusForbidden, "FORBIDDEN", "", "Custom forbidden")

	// Direct Call also applies ErrorMapper cleanly.
	_, err := r.Call(context.Background(), "item.get", nil)
	var te *trpc.TRPCError
	if !errors.As(err, &te) || te.Code != trpc.CodeNotFound || te.ErrorName != "NotFoundError" {
		t.Fatalf("Call mapped error = %+v (err=%v)", te, err)
	}
}

func TestResponseEffectsBatchCookiesAndCSRFHook(t *testing.T) {
	t.Parallel()

	// 1. Standalone ResponseEffects & EffectsResponseWriter behavior.
	eff := trpc.NewResponseEffects()
	eff.SetCookie(&http.Cookie{Name: "sid", Value: "v1", Path: "/"})
	eff.SetCookie(&http.Cookie{Name: "sid", Value: "v2", Path: "/"})
	eff.ClearCookie("old_cookie")
	eff.SetHeader("X-Custom", "one")
	eff.AddHeader("X-Multi", "a")
	eff.AddHeader("X-Multi", "b")
	eff.SetHeader("X-Remove", "gone")
	eff.DelHeader("X-Remove")
	eff.AddEffect(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("X-Mutator", "ran")
	})

	if ck, ok := eff.Cookie("sid"); !ok || ck.Value != "v2" {
		t.Fatalf("Cookie(sid) = (%+v, %v)", ck, ok)
	}
	if eff.Header("X-Custom") != "one" || eff.Header("X-Remove") != "" {
		t.Fatalf("unexpected Header inspection: custom=%q remove=%q", eff.Header("X-Custom"), eff.Header("X-Remove"))
	}

	rawRec := httptest.NewRecorder()
	ew := &trpc.EffectsResponseWriter{ResponseWriter: rawRec, Effects: eff}
	_, _ = ew.Write([]byte("ok"))
	if ew.Unwrap() != rawRec {
		t.Fatal("EffectsResponseWriter.Unwrap mismatch")
	}
	cookies := rawRec.Result().Cookies()
	if len(cookies) != 2 {
		t.Fatalf("expected 2 deduplicated cookies (sid + old_cookie), got %d: %+v", len(cookies), cookies)
	}
	if rawRec.Header().Get("X-Mutator") != "ran" || rawRec.Header().Get("X-Remove") != "" {
		t.Fatalf("unexpected headers: %+v", rawRec.Header())
	}

	// 2. Router with CSRF hook (Origin allowlist + double-submit token), request/post hooks, and batched cookie/header effects.
	type userKey struct{}
	var postHookHits int
	r := trpc.NewRouter(
		trpc.WithSuperJSON(false),
		trpc.WithBasePath("/api/trpc"),
		trpc.WithCSRFHook(trpc.NewCSRFHook(trpc.CSRFConfig{
			AllowedOrigins: []string{"https://app.example.com", "https://*.preview.example.com"},
			AllowSameHost:  true,
			RequireOrigin:  true,
			CookieName:     "anti_csrf",
			HeaderName:     "X-CSRF-Token",
			ErrorHeader:    trpc.HeaderCSRFError,
			ErrorCode:      trpc.CodeUnauthorized,
		})),
		trpc.WithRequestHook(func(ctx context.Context, req *http.Request, effects *trpc.ResponseEffects) (context.Context, error) {
			effects.SetHeader("X-Session-Checked", "1")
			return context.WithValue(ctx, userKey{}, "kitze"), nil
		}),
		trpc.WithResponseEffectsHook(func(_ context.Context, _ *http.Request, effects *trpc.ResponseEffects) {
			postHookHits++
			effects.SetHeader("X-Post-Hook", "ok")
		}),
		trpc.WithResponseEffect(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("X-Router-Effect", "yes")
		}),
	)

	r.Mutation("auth.login", func(c *trpc.Context) (any, error) {
		c.SetCookie(&http.Cookie{Name: "session", Value: "tok_123", Path: "/", HttpOnly: true})
		c.SetHeader("X-Proc-A", "1")
		c.AddResponseEffect(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("X-Proc-Mutator", "applied")
		})
		return map[string]any{"user": c.Context().Value(userKey{})}, nil
	})
	r.Mutation("auth.clearOld", func(c *trpc.Context) (any, error) {
		c.ClearCookie("legacy_session")
		c.Effects().SetHeader("X-Proc-B", "2")
		return map[string]bool{"cleared": true}, nil
	})
	r.Query("ping", func(c *trpc.Context) (any, error) {
		return "pong", nil
	})

	// (a) Untrusted origin on POST is rejected with 401 + csrf-error: true + errorName=CSRFTokenMismatchError!
	badOriginReq := httptest.NewRequest(http.MethodPost, "/api/trpc/auth.login", strings.NewReader(`{}`))
	badOriginReq.Header.Set("Content-Type", "application/json")
	badOriginReq.Header.Set("Origin", "https://evil.attacker.test")
	badOriginReq.AddCookie(&http.Cookie{Name: "anti_csrf", Value: "tok"})
	badOriginReq.Header.Set("X-CSRF-Token", "tok")
	badRec := httptest.NewRecorder()
	r.ServeHTTP(badRec, badOriginReq)
	if badRec.Code != http.StatusUnauthorized {
		t.Fatalf("bad origin status=%d, want 401; body=%s", badRec.Code, badRec.Body.String())
	}
	if badRec.Header().Get(trpc.HeaderCSRFError) != "true" {
		t.Fatalf("expected csrf-error=true header, got %+v", badRec.Header())
	}
	if !strings.Contains(badRec.Body.String(), `"CSRFTokenMismatchError"`) {
		t.Fatalf("expected CSRFTokenMismatchError in body: %s", badRec.Body.String())
	}

	// (b) Missing Origin with RequireOrigin=true is rejected.
	noOriginReq := httptest.NewRequest(http.MethodPost, "/api/trpc/auth.login", strings.NewReader(`{}`))
	noOriginReq.Header.Set("Content-Type", "application/json")
	noOriginReq.AddCookie(&http.Cookie{Name: "anti_csrf", Value: "tok"})
	noOriginReq.Header.Set("X-CSRF-Token", "tok")
	noOriginRec := httptest.NewRecorder()
	r.ServeHTTP(noOriginRec, noOriginReq)
	if noOriginRec.Code != http.StatusUnauthorized || noOriginRec.Header().Get(trpc.HeaderCSRFError) != "true" {
		t.Fatalf("missing origin expected 401 + csrf-error, got %d %+v", noOriginRec.Code, noOriginRec.Header())
	}

	// (c) Valid wildcard origin but mismatched CSRF token is rejected.
	badTokReq := httptest.NewRequest(http.MethodPost, "/api/trpc/auth.login", strings.NewReader(`{}`))
	badTokReq.Header.Set("Content-Type", "application/json")
	badTokReq.Header.Set("Origin", "https://pr-42.preview.example.com")
	badTokReq.AddCookie(&http.Cookie{Name: "anti_csrf", Value: "tok_a"})
	badTokReq.Header.Set("X-CSRF-Token", "tok_b")
	badTokRec := httptest.NewRecorder()
	r.ServeHTTP(badTokRec, badTokReq)
	if badTokRec.Code != http.StatusUnauthorized || badTokRec.Header().Get(trpc.HeaderCSRFError) != "true" {
		t.Fatalf("mismatched csrf token expected 401 + csrf-error, got %d", badTokRec.Code)
	}

	// (d) Valid batched POST mutation with trusted wildcard origin + matching CSRF token succeeds
	// and flushes cookies & headers from pre-hook, both batch procedures, post-hook, and router effect!
	batchReq := httptest.NewRequest(http.MethodPost, "/api/trpc/auth.login,auth.clearOld?batch=1", strings.NewReader(`{"0":{},"1":{}}`))
	batchReq.Header.Set("Content-Type", "application/json")
	batchReq.Header.Set("Origin", "https://pr-42.preview.example.com")
	batchReq.AddCookie(&http.Cookie{Name: "anti_csrf", Value: "good_csrf_token"})
	batchReq.Header.Set("X-CSRF-Token", "good_csrf_token")
	batchRec := httptest.NewRecorder()
	r.ServeHTTP(batchRec, batchReq)
	if batchRec.Code != http.StatusOK {
		t.Fatalf("valid batch POST status=%d, body=%s", batchRec.Code, batchRec.Body.String())
	}
	if !strings.Contains(batchRec.Body.String(), `"kitze"`) {
		t.Fatalf("expected user from request hook in response: %s", batchRec.Body.String())
	}
	for k, want := range map[string]string{
		"X-Session-Checked": "1",
		"X-Proc-A":          "1",
		"X-Proc-B":          "2",
		"X-Proc-Mutator":    "applied",
		"X-Post-Hook":       "ok",
		"X-Router-Effect":   "yes",
	} {
		if got := batchRec.Header().Get(k); got != want {
			t.Fatalf("batch header %s = %q, want %q", k, got, want)
		}
	}
	gotCookies := map[string]*http.Cookie{}
	for _, ck := range batchRec.Result().Cookies() {
		gotCookies[ck.Name] = ck
	}
	if gotCookies["session"] == nil || gotCookies["session"].Value != "tok_123" || !gotCookies["session"].HttpOnly {
		t.Fatalf("missing/invalid session cookie: %+v", gotCookies["session"])
	}
	if gotCookies["legacy_session"] == nil || gotCookies["legacy_session"].MaxAge != -1 {
		t.Fatalf("missing/invalid cleared legacy_session cookie: %+v", gotCookies["legacy_session"])
	}
	if postHookHits != 1 {
		t.Fatalf("postHookHits = %d, want 1", postHookHits)
	}

	// (e) GET streaming batch skips POST-only CSRF check and still flushes pre-request hook headers!
	streamReq := httptest.NewRequest(http.MethodGet, "/api/trpc/ping?batch=1", nil)
	streamReq.Header.Set("trpc-accept", "application/jsonl")
	streamRec := httptest.NewRecorder()
	r.ServeHTTP(streamRec, streamReq)
	if streamRec.Code != http.StatusOK {
		t.Fatalf("stream status=%d", streamRec.Code)
	}
	if streamRec.Header().Get("X-Session-Checked") != "1" || streamRec.Header().Get("X-Router-Effect") != "yes" {
		t.Fatalf("expected pre-request & router effects on JSONL stream: %+v", streamRec.Header())
	}
	sc := bufio.NewScanner(strings.NewReader(streamRec.Body.String()))
	lines := 0
	for sc.Scan() {
		if strings.TrimSpace(sc.Text()) != "" {
			lines++
		}
	}
	if lines != 2 {
		t.Fatalf("expected 2 JSONL lines, got %d", lines)
	}
}
