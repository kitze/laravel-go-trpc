package trpc_test

import (
	"bufio"
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"math/big"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	laravel "go.laravel.com"
	"go.laravel.com/config"

	"github.com/kitze/laravel-go-trpc"
)

func TestSuperJSONEncodeDecodeComplex(t *testing.T) {
	t.Parallel()

	ts := time.Date(2026, 12, 5, 22, 30, 45, 123000000, time.UTC)
	ts2 := time.Date(2025, 1, 2, 3, 4, 5, 0, time.UTC)
	bigVal, _ := new(big.Int).SetString("90071992547409931234567890", 10)
	uid := uuid.MustParse("11111111-2222-3333-4444-555555555555")

	type Embedded struct {
		ID uuid.UUID `json:"id"`
	}
	type Item struct {
		Embedded
		CreatedAt time.Time       `json:"createdAt"`
		UpdatedAt *time.Time      `json:"updatedAt"`
		DeletedAt *time.Time      `json:"deletedAt"`
		NullTime  sql.NullTime    `json:"nullTime"`
		NullEmpty sql.NullTime    `json:"nullEmpty"`
		Amount    *big.Int        `json:"amount"`
		Optional  trpc.Undefined  `json:"optional"`
		RawMeta   json.RawMessage `json:"rawMeta"`
		EmptyList []string        `json:"emptyList"`
		NilList   []string        `json:"nilList"`
		DottedMap map[string]any  `json:"dottedMap"`
		Hidden    string          `json:"-"`
		Omitted   string          `json:"omitted,omitempty"`
	}

	item := Item{
		Embedded:  Embedded{ID: uid},
		CreatedAt: ts,
		UpdatedAt: &ts2,
		DeletedAt: nil,
		NullTime:  sql.NullTime{Time: ts2, Valid: true},
		NullEmpty: sql.NullTime{Valid: false},
		Amount:    bigVal,
		Optional:  trpc.Undefined{},
		RawMeta:   json.RawMessage(`{"nested":true,"count":42}`),
		EmptyList: []string{},
		NilList:   nil,
		DottedMap: map[string]any{
			"a.b":   ts,
			`c\d`:   trpc.BigIntFromInt64(99),
			"plain": "ok",
		},
		Hidden:  "secret",
		Omitted: "",
	}

	encodedBytes, err := trpc.MarshalSuperJSON(item)
	if err != nil {
		t.Fatalf("MarshalSuperJSON failed: %v", err)
	}

	var env map[string]any
	if err := json.Unmarshal(encodedBytes, &env); err != nil {
		t.Fatalf("unmarshal envelope: %v", err)
	}

	jObj := env["json"].(map[string]any)
	if jObj["id"] != uid.String() {
		t.Fatalf("got id=%v, want %s", jObj["id"], uid.String())
	}
	if _, exists := jObj["Hidden"]; exists {
		t.Fatalf("expected json:\"-\" field Hidden to be omitted")
	}
	if _, exists := jObj["omitted"]; exists {
		t.Fatalf("expected omitempty field omitted to be omitted")
	}
	if jObj["createdAt"] != "2026-12-05T22:30:45.123Z" {
		t.Fatalf("got createdAt=%v", jObj["createdAt"])
	}
	if jObj["deletedAt"] != nil {
		t.Fatalf("expected deletedAt=nil, got %v", jObj["deletedAt"])
	}
	if jObj["nullEmpty"] != nil {
		t.Fatalf("expected nullEmpty=nil, got %v", jObj["nullEmpty"])
	}
	if list, ok := jObj["emptyList"].([]any); !ok || len(list) != 0 {
		t.Fatalf("expected empty array [], got %#v", jObj["emptyList"])
	}
	if jObj["nilList"] != nil {
		t.Fatalf("expected nilList=null, got %#v", jObj["nilList"])
	}
	rawMeta := jObj["rawMeta"].(map[string]any)
	if rawMeta["nested"] != true {
		t.Fatalf("expected json.RawMessage preserved as object, got %#v", jObj["rawMeta"])
	}

	meta := env["meta"].(map[string]any)
	if meta["v"] != float64(1) {
		t.Fatalf("expected meta.v=1, got %v", meta["v"])
	}
	vals := meta["values"].(map[string]any)
	for _, key := range []string{"createdAt", "updatedAt", "nullTime", `dottedMap.a\.b`} {
		ann, ok := vals[key].([]any)
		if !ok || len(ann) != 1 || ann[0] != "Date" {
			t.Fatalf("expected meta.values[%q]=[\"Date\"], got %#v", key, vals[key])
		}
	}
	for _, key := range []string{"amount", `dottedMap.c\\d`} {
		ann, ok := vals[key].([]any)
		if !ok || len(ann) != 1 || ann[0] != "bigint" {
			t.Fatalf("expected meta.values[%q]=[\"bigint\"], got %#v", key, vals[key])
		}
	}
	if ann, ok := vals["optional"].([]any); !ok || ann[0] != "undefined" {
		t.Fatalf("expected optional=[\"undefined\"], got %#v", vals["optional"])
	}

	// Decode back into generic map and verify Date, BigInt, Undefined, escaped keys!
	decodedAny, err := trpc.DecodeSuperJSON(encodedBytes)
	if err != nil {
		t.Fatalf("DecodeSuperJSON failed: %v", err)
	}
	decMap := decodedAny.(map[string]any)
	gotTime, ok := decMap["createdAt"].(time.Time)
	if !ok || !gotTime.Equal(ts) {
		t.Fatalf("decoded createdAt=%#v, want %v", decMap["createdAt"], ts)
	}
	gotBig, ok := decMap["amount"].(*big.Int)
	if !ok || gotBig.Cmp(bigVal) != 0 {
		t.Fatalf("decoded amount=%#v, want %v", decMap["amount"], bigVal)
	}
	if _, exists := decMap["optional"]; exists {
		t.Fatalf("expected undefined field optional to be pruned on decode")
	}
	gotDotted := decMap["dottedMap"].(map[string]any)
	if dt, ok := gotDotted["a.b"].(time.Time); !ok || !dt.Equal(ts) {
		t.Fatalf("decoded dottedMap[a.b]=%#v, want %v", gotDotted["a.b"], ts)
	}
	if bi, ok := gotDotted[`c\d`].(*big.Int); !ok || bi.Int64() != 99 {
		t.Fatalf("decoded dottedMap[c\\d]=%#v, want 99", gotDotted[`c\d`])
	}

	// UnmarshalSuperJSON into typed struct
	type DecodedInput struct {
		ID        uuid.UUID  `json:"id"`
		CreatedAt time.Time  `json:"createdAt"`
		UpdatedAt *time.Time `json:"updatedAt"`
		Amount    *big.Int   `json:"amount"`
		Optional  *string    `json:"optional"`
	}
	var typed DecodedInput
	if err := trpc.UnmarshalSuperJSON(encodedBytes, &typed); err != nil {
		t.Fatalf("UnmarshalSuperJSON failed: %v", err)
	}
	if typed.ID != uid || !typed.CreatedAt.Equal(ts) || typed.UpdatedAt == nil || !typed.UpdatedAt.Equal(ts2) {
		t.Fatalf("typed unmarshal mismatch: %+v", typed)
	}
	if typed.Amount == nil || typed.Amount.Cmp(bigVal) != 0 {
		t.Fatalf("typed Amount=%v, want %v", typed.Amount, bigVal)
	}
	if typed.Optional != nil {
		t.Fatalf("typed Optional=%v, want nil", typed.Optional)
	}
}

func TestSuperJSONRootSpecials(t *testing.T) {
	t.Parallel()

	// Root Date
	now := time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC)
	jv, meta := trpc.EncodeSuperJSON(now)
	if jv != "2026-05-01T12:00:00.000Z" || meta == nil {
		t.Fatalf("unexpected root Date encode: jv=%v meta=%+v", jv, meta)
	}
	if arr, ok := meta.Values.([]any); !ok || len(arr) != 1 || arr[0] != "Date" {
		t.Fatalf("expected root meta.values=[\"Date\"], got %#v", meta.Values)
	}

	// Root Undefined
	b, err := trpc.MarshalSuperJSON(trpc.Undefined{})
	if err != nil {
		t.Fatal(err)
	}
	var dst struct{ Name string }
	dst.Name = "keep"
	if err := trpc.UnmarshalSuperJSON(b, &dst); err != nil {
		t.Fatal(err)
	}
	if dst.Name != "keep" {
		t.Fatalf("expected undefined input to be no-op, got %q", dst.Name)
	}

	// Special floats
	bFloats, err := trpc.MarshalSuperJSON(map[string]float64{
		"nan":    math.NaN(),
		"posInf": math.Inf(1),
		"negInf": math.Inf(-1),
		"negZ":   math.Copysign(0, -1),
	})
	if err != nil {
		t.Fatal(err)
	}
	dec, err := trpc.DecodeSuperJSON(bFloats)
	if err != nil {
		t.Fatal(err)
	}
	fm := dec.(map[string]any)
	if !math.IsNaN(fm["nan"].(float64)) || !math.IsInf(fm["posInf"].(float64), 1) || !math.IsInf(fm["negInf"].(float64), -1) {
		t.Fatalf("unexpected decoded special floats: %#v", fm)
	}
	if nz := fm["negZ"].(float64); nz != 0 || !math.Signbit(nz) {
		t.Fatalf("expected -0, got %v (signbit=%v)", nz, math.Signbit(nz))
	}
}

func TestRouterBatchSingleAndErrors(t *testing.T) {
	t.Parallel()

	r := trpc.NewRouter()
	r.Use(func(next trpc.HandlerFunc) trpc.HandlerFunc {
		return func(c *trpc.Context) (any, error) {
			if tok := c.Headers().Get("Authorization"); tok == "Bearer ok" {
				c.Set("user", "kitze")
			}
			return next(c)
		}
	})

	type EchoIn struct {
		Text string    `json:"text"`
		At   time.Time `json:"at"`
	}
	type EchoOut struct {
		Echo string    `json:"echo"`
		At   time.Time `json:"at"`
		User string    `json:"user"`
	}

	trpc.QueryTyped(r, "util.echo", func(c *trpc.Context, in EchoIn) (EchoOut, error) {
		u, _ := c.Get("user")
		us, _ := u.(string)
		return EchoOut{Echo: in.Text, At: in.At, User: us}, nil
	})

	authed := r.Group("secret", func(next trpc.HandlerFunc) trpc.HandlerFunc {
		return func(c *trpc.Context) (any, error) {
			if _, ok := c.Get("user"); !ok {
				return nil, trpc.Unauthorized("Login required")
			}
			return next(c)
		}
	})
	authed.Query("data", func(c *trpc.Context) (any, error) {
		return map[string]string{"flag": "ok"}, nil
	})

	r.Mutation("post.create", func(c *trpc.Context) (any, error) {
		var in struct {
			Title string `json:"title"`
		}
		if err := c.Bind(&in); err != nil {
			return nil, err
		}
		if in.Title == "" {
			return nil, trpc.BadRequest("title is required")
		}
		return map[string]any{"id": "p_1", "title": in.Title, "createdAt": time.Now().UTC()}, nil
	})

	r.Query("boom.panic", func(c *trpc.Context) (any, error) {
		panic("kaboom")
	})

	srv := httptest.NewServer(r.HTTPHandler("/api/trpc"))
	defer srv.Close()

	// 1. Standard non-batched GET query with SuperJSON Date
	inBytes, _ := trpc.MarshalSuperJSON(EchoIn{
		Text: "hello",
		At:   time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC),
	})
	req, _ := http.NewRequest(http.MethodGet, srv.URL+"/api/trpc/util.echo?input="+url.QueryEscape(string(inBytes)), nil)
	req.Header.Set("Authorization", "Bearer ok")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status=%d, want 200", resp.StatusCode)
	}
	var single struct {
		Result struct {
			Data json.RawMessage `json:"data"`
		} `json:"result"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&single); err != nil {
		t.Fatal(err)
	}
	var out EchoOut
	if err := trpc.UnmarshalSuperJSON(single.Result.Data, &out); err != nil {
		t.Fatal(err)
	}
	if out.Echo != "hello" || out.User != "kitze" || out.At.Year() != 2026 {
		t.Fatalf("unexpected single output: %+v", out)
	}

	// 2. Standard batch GET with mixed 200 + 401 -> HTTP 207 Multi-Status
	batchInput := `{"0":` + string(inBytes) + `,"1":{"json":null,"meta":{"values":["undefined"],"v":1}}}`
	resp2, err := http.Get(srv.URL + "/api/trpc/util.echo,secret.data?batch=1&input=" + url.QueryEscape(batchInput))
	if err != nil {
		t.Fatal(err)
	}
	defer resp2.Body.Close()
	if resp2.StatusCode != http.StatusMultiStatus {
		t.Fatalf("mixed batch status=%d, want 207", resp2.StatusCode)
	}
	var batchResp []map[string]any
	if err := json.NewDecoder(resp2.Body).Decode(&batchResp); err != nil {
		t.Fatal(err)
	}
	if len(batchResp) != 2 {
		t.Fatalf("batch len=%d, want 2", len(batchResp))
	}
	if _, ok := batchResp[0]["result"]; !ok {
		t.Fatalf("expected item 0 result, got %#v", batchResp[0])
	}
	if _, ok := batchResp[1]["error"]; !ok {
		t.Fatalf("expected item 1 error, got %#v", batchResp[1])
	}

	// 3. GET on mutation must return 405 METHOD_NOT_SUPPORTED
	resp3, err := http.Get(srv.URL + "/api/trpc/post.create")
	if err != nil {
		t.Fatal(err)
	}
	defer resp3.Body.Close()
	if resp3.StatusCode != http.StatusMethodNotAllowed {
		t.Fatalf("GET mutation status=%d, want 405", resp3.StatusCode)
	}

	// 4. POST method override on query (used by leaderboard.levelsForUsers)
	postQueryBody := `{"0":` + string(inBytes) + `}`
	resp4, err := http.Post(srv.URL+"/api/trpc/util.echo?batch=1", "application/json", strings.NewReader(postQueryBody))
	if err != nil {
		t.Fatal(err)
	}
	defer resp4.Body.Close()
	if resp4.StatusCode != http.StatusOK {
		t.Fatalf("POST query override status=%d, want 200", resp4.StatusCode)
	}

	// 5. Panic recovery returns 500 INTERNAL_SERVER_ERROR
	resp5, err := http.Get(srv.URL + "/api/trpc/boom.panic")
	if err != nil {
		t.Fatal(err)
	}
	defer resp5.Body.Close()
	if resp5.StatusCode != http.StatusInternalServerError {
		t.Fatalf("panic status=%d, want 500", resp5.StatusCode)
	}
}

func TestJSONLBatchStreamingOrderAndConcurrency(t *testing.T) {
	t.Parallel()

	r := trpc.NewRouter()
	var fastDone atomic.Bool

	r.Query("slow", func(c *trpc.Context) (any, error) {
		time.Sleep(40 * time.Millisecond)
		return map[string]any{"which": "slow", "at": time.Now().UTC()}, nil
	})
	r.Query("fast", func(c *trpc.Context) (any, error) {
		fastDone.Store(true)
		return map[string]any{"which": "fast", "at": time.Now().UTC()}, nil
	})
	r.Query("fail", func(c *trpc.Context) (any, error) {
		return nil, trpc.Forbidden("No access")
	})

	srv := httptest.NewServer(r.HTTPHandler("/api/trpc"))
	defer srv.Close()

	req, _ := http.NewRequest(http.MethodGet, srv.URL+"/api/trpc/slow,fast,fail?batch=1", nil)
	req.Header.Set("trpc-accept", "application/jsonl")

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("stream status=%d, want 200", resp.StatusCode)
	}
	if !strings.Contains(resp.Header.Get("Content-Type"), "application/json") {
		t.Fatalf("stream content-type=%q, want application/json", resp.Header.Get("Content-Type"))
	}

	var lines []string
	sc := bufio.NewScanner(resp.Body)
	for sc.Scan() {
		if line := strings.TrimSpace(sc.Text()); line != "" {
			lines = append(lines, line)
		}
	}
	if err := sc.Err(); err != nil {
		t.Fatal(err)
	}
	// 1 head line + 3 chunk lines = 4 JSONL lines
	if len(lines) != 4 {
		t.Fatalf("got %d JSONL lines, want 4:\n%s", len(lines), strings.Join(lines, "\n"))
	}

	// Verify head line has keys "0", "1", "2"
	headAny, err := trpc.DecodeSuperJSON([]byte(lines[0]))
	if err != nil {
		t.Fatalf("decode head: %v", err)
	}
	headMap := headAny.(map[string]any)
	for _, k := range []string{"0", "1", "2"} {
		if _, ok := headMap[k]; !ok {
			t.Fatalf("head missing key %q: %#v", k, headMap)
		}
	}

	// Verify chunk lines contain indices 0, 1, 2 (and slow chunk 0 has Date annotation)
	seen := map[int64]bool{}
	for _, line := range lines[1:] {
		chunkAny, err := trpc.DecodeSuperJSON([]byte(line))
		if err != nil {
			t.Fatalf("decode chunk %s: %v", line, err)
		}
		chunk := chunkAny.([]any)
		idx := chunk[0].(int64)
		seen[idx] = true
		if idx == 2 {
			// Ensure error shape is nested at chunk[2][0][0]["error"]
			entry := chunk[2].([]any)[0].([]any)[0].(map[string]any)
			errObj := entry["error"].(map[string]any)
			if errObj["message"] != "No access" {
				t.Fatalf("unexpected error chunk: %#v", errObj)
			}
		} else {
			entry := chunk[2].([]any)[0].([]any)[0].(map[string]any)
			data := entry["result"].(map[string]any)["data"].(map[string]any)
			if _, ok := data["at"].(time.Time); !ok {
				t.Fatalf("expected chunk %d data.at to decode as time.Time, got %#v", idx, data["at"])
			}
		}
	}
	if len(seen) != 3 {
		t.Fatalf("expected chunks 0,1,2, got %#v", seen)
	}
}

func TestLaravelPackageIntegration(t *testing.T) {
	t.Parallel()

	cfg := config.Default()
	cfg.App.Env = config.Testing
	cfg.App.Key = "base64:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA="
	cfg.Cache.Store = "memory"
	cfg.Session.Driver = "memory"

	app, err := laravel.New(laravel.Options{
		Config: cfg,
		Env:    config.NewEnv(nil),
		Packages: []laravel.Package{
			trpc.New(func(cfg *trpc.Config) {
				cfg.RegisterRoutes = func(r *trpc.Router) {
					r.Query("health.check", func(c *trpc.Context) (any, error) {
						// Verify trpc.From(c.Context()) works inside Laravel requests!
						if trpc.From(c.Context()) == nil {
							return nil, trpc.InternalError("missing router in service container")
						}
						return map[string]any{"ok": true, "now": time.Date(2026, 12, 5, 0, 0, 0, 0, time.UTC)}, nil
					})
					r.Mutation("todo.add", func(c *trpc.Context) (any, error) {
						var in struct {
							Title string `json:"title"`
						}
						if err := c.Bind(&in); err != nil {
							return nil, err
						}
						return map[string]any{"added": in.Title}, nil
					})
				}
			}),
		},
	})
	if err != nil {
		t.Fatalf("laravel.New failed: %v", err)
	}
	defer app.Close()

	// Query through Laravel's /api/trpc/{path...}
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "http://localhost/api/trpc/health.check", nil)
	app.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("Laravel GET status=%d, body=%s", rec.Code, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), `"2026-12-05T00:00:00.000Z"`) || !strings.Contains(rec.Body.String(), `"Date"`) {
		t.Fatalf("unexpected Laravel tRPC response: %s", rec.Body.String())
	}

	// Mutation through Laravel's /api/trpc/{path...}
	body, _ := trpc.MarshalSuperJSON(map[string]string{"title": "Ship Go"})
	rec2 := httptest.NewRecorder()
	req2 := httptest.NewRequest(http.MethodPost, "http://localhost/api/trpc/todo.add", bytes.NewReader(body))
	req2.Header.Set("Content-Type", "application/json")
	app.ServeHTTP(rec2, req2)
	if rec2.Code != http.StatusOK {
		t.Fatalf("Laravel POST status=%d, body=%s", rec2.Code, rec2.Body.String())
	}
	if !strings.Contains(rec2.Body.String(), `"Ship Go"`) {
		t.Fatalf("unexpected Laravel tRPC mutation response: %s", rec2.Body.String())
	}

	// Direct Call API
	router := trpc.NewRouter()
	router.Query("ping", func(c *trpc.Context) (any, error) { return "pong", nil })
	got, err := router.Call(context.Background(), "ping", nil)
	if err != nil || got != "pong" {
		t.Fatalf("Call got (%v, %v), want (pong, nil)", got, err)
	}
}

type failingJSONSecret struct {
	Token string
}

func (failingJSONSecret) MarshalJSON() ([]byte, error) {
	return nil, errors.New("refuse marshal")
}

type emptyJSONMarshaler struct {
	Token string
}

func (emptyJSONMarshaler) MarshalJSON() ([]byte, error) {
	return nil, nil
}

type failingTextSecret struct {
	Token string
}

func (failingTextSecret) MarshalText() ([]byte, error) {
	return nil, errors.New("refuse text marshal")
}

func TestSuperJSONSecurityAndCorrectnessFixes(t *testing.T) {
	t.Parallel()

	// 1. Exponential DAG bomb via referentialEqualities is rejected immediately.
	jsonNodes := map[string]any{"n0": []any{"x"}}
	refEq := map[string]any{}
	for i := 1; i <= 30; i++ {
		prev := fmt.Sprintf("n%d", i-1)
		cur := fmt.Sprintf("n%d", i)
		jsonNodes[cur] = []any{nil, nil}
		refEq[prev] = []any{cur + ".0", cur + ".1"}
	}
	bombBytes, err := json.Marshal(map[string]any{
		"json": jsonNodes,
		"meta": map[string]any{"v": 1, "referentialEqualities": refEq},
	})
	if err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	var bombDst map[string]any
	if err := trpc.UnmarshalSuperJSON(bombBytes, &bombDst); err == nil || !strings.Contains(err.Error(), "expansion limit") {
		t.Fatalf("expected expansion limit error on DAG bomb, got %v", err)
	}
	if _, err := trpc.DecodeSuperJSON(bombBytes); err == nil || !strings.Contains(err.Error(), "expansion limit") {
		t.Fatalf("DecodeSuperJSON expected expansion limit error on DAG bomb, got %v", err)
	}
	if time.Since(start) > 500*time.Millisecond {
		t.Fatalf("DAG bomb check took too long: %v", time.Since(start))
	}

	// 2. Flat large-string amplification via referentialEqualities is rejected.
	bigStr := strings.Repeat("A", 1<<20) // 1 MiB
	ampObj := map[string]any{"big": bigStr}
	targets := make([]any, 0, 20)
	for i := range 20 {
		k := fmt.Sprintf("k%d", i)
		ampObj[k] = nil
		targets = append(targets, k)
	}
	ampBytes, _ := json.Marshal(map[string]any{
		"json": ampObj,
		"meta": map[string]any{"v": 1, "referentialEqualities": map[string]any{"big": targets}},
	})
	if err := trpc.UnmarshalSuperJSON(ampBytes, &bombDst); err == nil || !strings.Contains(err.Error(), "expansion limit") {
		t.Fatalf("expected expansion limit error on string amplification, got %v", err)
	}

	// 3. Direct, indirect, and root cycles are rejected cleanly.
	cyclePayloads := []string{
		`{"json":{"a":{"x":1}},"meta":{"v":1,"referentialEqualities":{"a":["a.x"]}}}`,
		`{"json":{"a":{"x":1},"b":{"x":1}},"meta":{"v":1,"referentialEqualities":{"a":["b.x"],"b":["a.x"]}}}`,
		`{"json":{"k":null},"meta":{"v":1,"referentialEqualities":[["k"]]}}`,
	}
	for _, p := range cyclePayloads {
		if _, err := trpc.DecodeSuperJSON([]byte(p)); err == nil || !strings.Contains(err.Error(), "cycle") {
			t.Fatalf("expected cycle error for %s, got %v", p, err)
		}
	}

	// Legitimate small acyclic referential equality still works.
	legitRef := `{"json":{"a":{"v":42},"b":null},"meta":{"v":1,"referentialEqualities":{"a":["b"]}}}`
	var legitOut struct {
		A struct{ V int } `json:"a"`
		B struct{ V int } `json:"b"`
	}
	if err := trpc.UnmarshalSuperJSON([]byte(legitRef), &legitOut); err != nil {
		t.Fatalf("legit refEq failed: %v", err)
	}
	if legitOut.A.V != 42 || legitOut.B.V != 42 {
		t.Fatalf("legit refEq = %+v", legitOut)
	}

	// 4. Failing / empty json.Marshaler and TextMarshaler return errors instead of reflecting private struct fields.
	for _, bad := range []any{
		failingJSONSecret{Token: "top-secret"},
		emptyJSONMarshaler{Token: "top-secret"},
		failingTextSecret{Token: "top-secret"},
	} {
		b, err := trpc.MarshalSuperJSON(bad)
		if err == nil {
			t.Fatalf("MarshalSuperJSON(%T) unexpectedly succeeded: %s", bad, b)
		}
		if strings.Contains(string(b), "top-secret") {
			t.Fatalf("MarshalSuperJSON(%T) leaked secret field", bad)
		}
	}

	// 5. Typed uint64 binding preserves exact precision (no float64 rounding), and DecodeSuperJSON handles uint64 + >1e308.
	u64Input := `{"json":{"id":9223372036854775809,"max":18446744073709551615}}`
	var u64Dst struct {
		ID  uint64 `json:"id"`
		Max uint64 `json:"max"`
	}
	if err := trpc.UnmarshalSuperJSON([]byte(u64Input), &u64Dst); err != nil {
		t.Fatalf("uint64 UnmarshalSuperJSON: %v", err)
	}
	if u64Dst.ID != 9223372036854775809 || u64Dst.Max != 18446744073709551615 {
		t.Fatalf("uint64 precision lost: %+v", u64Dst)
	}
	decHuge, err := trpc.DecodeSuperJSON([]byte(`{"json":{"max":18446744073709551615,"huge":1e400}}`))
	if err != nil {
		t.Fatalf("DecodeSuperJSON huge: %v", err)
	}
	hm := decHuge.(map[string]any)
	if u, ok := hm["max"].(uint64); !ok || u != 18446744073709551615 {
		t.Fatalf("DecodeSuperJSON max = %T(%v), want uint64(MaxUint64)", hm["max"], hm["max"])
	}
	if num, ok := hm["huge"].(json.Number); !ok || num.String() != "1e400" {
		t.Fatalf("DecodeSuperJSON huge = %T(%v), want json.Number(1e400)", hm["huge"], hm["huge"])
	}

	// 6. Struct+first-field pointer and prefix re-slice do not trigger false cycles.
	type Inner struct {
		X int `json:"x"`
	}
	type Holder struct {
		First Inner  `json:"first"`
		Ptr   *Inner `json:"ptr"`
	}
	h := Holder{First: Inner{X: 7}}
	h.Ptr = &h.First
	hb, err := trpc.MarshalSuperJSON(&h)
	if err != nil {
		t.Fatalf("MarshalSuperJSON(&h): %v", err)
	}
	if !strings.Contains(string(hb), `"ptr":{"x":7}`) {
		t.Fatalf("false cycle dropped first-field pointer: %s", hb)
	}
	prefixSlice := make([]any, 2)
	prefixSlice[0] = 1
	prefixSlice[1] = prefixSlice[:1]
	pb, err := trpc.MarshalSuperJSON(prefixSlice)
	if err != nil {
		t.Fatalf("MarshalSuperJSON(prefixSlice): %v", err)
	}
	if !strings.Contains(string(pb), `[1,[1]]`) {
		t.Fatalf("false cycle dropped prefix re-slice: %s", pb)
	}

	// 7. float32 preservation, ,string parity, and ambiguous embedded field shadowing.
	type E1 struct{ ID int }
	type E2 struct{ ID int }
	type Deep struct{ ID int }
	type WrapDeep struct{ Deep }
	type FormattingTest struct {
		F32    float32 `json:"f32"`
		F32Str float32 `json:"f32s,string"`
		F64Str float64 `json:"f64s,string"`
		StrStr string  `json:"ss,string"`
		E1
		E2
		WrapDeep
	}
	ft := FormattingTest{
		F32:      0.1,
		F32Str:   0.1,
		F64Str:   1000000,
		StrStr:   "foo",
		E1:       E1{ID: 1},
		E2:       E2{ID: 2},
		WrapDeep: WrapDeep{Deep: Deep{ID: 99}},
	}
	ftBytes, err := trpc.MarshalSuperJSON(ft)
	if err != nil {
		t.Fatalf("MarshalSuperJSON(ft): %v", err)
	}
	wantJSON, _ := json.Marshal(ft)
	var ftEnv struct {
		JSON json.RawMessage `json:"json"`
	}
	if err := json.Unmarshal(ftBytes, &ftEnv); err != nil {
		t.Fatal(err)
	}
	if string(ftEnv.JSON) != string(wantJSON) {
		t.Fatalf("SuperJSON formatting diverged from encoding/json:\n got: %s\nwant: %s", ftEnv.JSON, wantJSON)
	}

	// 8. UnmarshalSuperJSON supports all-string-key SuperJSON "map" and gives clear error on NaN.
	mapPayload := `{"json":{"scores":[["alice",10],["bob",20]]},"meta":{"v":1,"values":{"scores":["map"]}}}`
	var mapDst struct {
		Scores map[string]int `json:"scores"`
	}
	if err := trpc.UnmarshalSuperJSON([]byte(mapPayload), &mapDst); err != nil {
		t.Fatalf("UnmarshalSuperJSON map: %v", err)
	}
	if mapDst.Scores["alice"] != 10 || mapDst.Scores["bob"] != 20 {
		t.Fatalf("UnmarshalSuperJSON map = %+v", mapDst.Scores)
	}
	nanPayload := `{"json":{"v":"NaN"},"meta":{"v":1,"values":{"v":["number"]}}}`
	var nanDst struct{ V float64 }
	if err := trpc.UnmarshalSuperJSON([]byte(nanPayload), &nanDst); err == nil || !strings.Contains(err.Error(), "non-finite") {
		t.Fatalf("expected non-finite error for NaN in UnmarshalSuperJSON, got %v", err)
	}
}

type unwrappedRecorder struct {
	w       *httptest.ResponseRecorder
	flushed atomic.Int32
}

func (u *unwrappedRecorder) Header() http.Header         { return u.w.Header() }
func (u *unwrappedRecorder) WriteHeader(statusCode int)  { u.w.WriteHeader(statusCode) }
func (u *unwrappedRecorder) Write(p []byte) (int, error) { return u.w.Write(p) }
func (u *unwrappedRecorder) Unwrap() http.ResponseWriter {
	return &countingFlusher{w: u.w, flushed: &u.flushed}
}

type countingFlusher struct {
	w       *httptest.ResponseRecorder
	flushed *atomic.Int32
}

func (c *countingFlusher) Header() http.Header         { return c.w.Header() }
func (c *countingFlusher) WriteHeader(statusCode int)  { c.w.WriteHeader(statusCode) }
func (c *countingFlusher) Write(p []byte) (int, error) { return c.w.Write(p) }
func (c *countingFlusher) Flush()                      { c.flushed.Add(1); c.w.Flush() }

func TestHTTPCSRFErrorRedactionRacesAndStreamingHardening(t *testing.T) {
	t.Parallel()

	var hookMu sync.Mutex
	var hookErrs []*trpc.Error

	sharedSentinel := &trpc.Error{Code: trpc.CodeForbidden}

	r := trpc.NewRouter(trpc.WithOnError(func(_ context.Context, _ string, err *trpc.Error) {
		hookMu.Lock()
		hookErrs = append(hookErrs, err)
		hookMu.Unlock()
	}))

	r.Mutation("account.toggle", func(c *trpc.Context) (any, error) {
		return map[string]bool{"ok": true}, nil
	})
	r.Query("db.fail", func(c *trpc.Context) (any, error) {
		return nil, errors.New("postgres://admin:supersecret@db.internal/prod")
	})
	r.Query("panic.leak", func(c *trpc.Context) (any, error) {
		panic("dsn=secret-panic-value")
	})
	r.Query("sentinel.denied", func(c *trpc.Context) (any, error) {
		return nil, sharedSentinel
	})
	r.Query("bad.marshal", func(c *trpc.Context) (any, error) {
		return failingJSONSecret{Token: "never-expose"}, nil
	})
	r.Query("cookie.stream", func(c *trpc.Context) (any, error) {
		committed := c.ResponseCommitted()
		c.SetCookie(&http.Cookie{Name: "sid", Value: "abc"})
		return map[string]bool{"committed": committed}, nil
	})

	srv := httptest.NewServer(r.HTTPHandler("/api/trpc"))
	t.Cleanup(srv.Close)

	// 1. Headerless POST (empty body & JSON body) and bogus prefix Content-Type must be rejected with 415.
	for _, tc := range []struct {
		name string
		ct   string
		body string
	}{
		{"empty-ct-with-body", "", `{"json":{"enabled":false}}`},
		{"empty-ct-empty-body", "", ``},
		{"prefix-bypass", "application/jsonx", `{}`},
		{"text-plain", "text/plain", `{}`},
	} {
		req, _ := http.NewRequest(http.MethodPost, srv.URL+"/api/trpc/account.toggle", strings.NewReader(tc.body))
		if tc.ct != "" {
			req.Header.Set("Content-Type", tc.ct)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusUnsupportedMediaType {
			t.Fatalf("%s status = %d, want 415", tc.name, resp.StatusCode)
		}
	}
	// Proper application/json; charset=utf-8 succeeds.
	okReq, _ := http.NewRequest(http.MethodPost, srv.URL+"/api/trpc/account.toggle", nil)
	okReq.Header.Set("Content-Type", "application/json; charset=utf-8")
	okResp, err := http.DefaultClient.Do(okReq)
	if err != nil {
		t.Fatal(err)
	}
	_ = okResp.Body.Close()
	if okResp.StatusCode != http.StatusOK {
		t.Fatalf("valid JSON POST status = %d, want 200", okResp.StatusCode)
	}

	// 2. Raw unknown errors and panics are redacted on the wire, while Cause reaches WithOnError.
	for _, path := range []string{"db.fail", "panic.leak"} {
		resp, err := http.Get(srv.URL + "/api/trpc/" + path)
		if err != nil {
			t.Fatal(err)
		}
		body, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusInternalServerError {
			t.Fatalf("%s status = %d, want 500", path, resp.StatusCode)
		}
		if strings.Contains(string(body), "supersecret") || strings.Contains(string(body), "secret-panic-value") {
			t.Fatalf("%s leaked internal details on wire: %s", path, body)
		}
		if !strings.Contains(string(body), `"Internal server error"`) {
			t.Fatalf("%s missing generic message: %s", path, body)
		}
	}
	hookMu.Lock()
	var sawDBCause, sawPanicCause bool
	for _, he := range hookErrs {
		if he.Cause != nil && strings.Contains(he.Cause.Error(), "supersecret") {
			sawDBCause = true
		}
		if he.Cause != nil && strings.Contains(he.Cause.Error(), "secret-panic-value") {
			sawPanicCause = true
		}
	}
	hookMu.Unlock()
	if !sawDBCause || !sawPanicCause {
		t.Fatalf("WithOnError missing causes: db=%v panic=%v", sawDBCause, sawPanicCause)
	}

	// 3. Shared sentinel *Error is never mutated by concurrent AsError calls or WithData.
	respBatch, err := http.Get(srv.URL + "/api/trpc/sentinel.denied,sentinel.denied,sentinel.denied?batch=1")
	if err != nil {
		t.Fatal(err)
	}
	_ = respBatch.Body.Close()
	if sharedSentinel.Message != "" {
		t.Fatalf("sharedSentinel.Message was mutated to %q", sharedSentinel.Message)
	}
	withExtra := sharedSentinel.WithData("requestId", "r1")
	if sharedSentinel.Data != nil || withExtra.Data["requestId"] != "r1" {
		t.Fatalf("WithData mutated receiver: sentinel=%+v copy=%+v", sharedSentinel.Data, withExtra.Data)
	}

	// 4. JSONL stream: marshal failure emits error chunk for same idx, wrapped ResponseWriter flushes, and SetCookie triggers onError.
	rec := httptest.NewRecorder()
	wrapped := &unwrappedRecorder{w: rec}
	streamReq := httptest.NewRequest(http.MethodGet, "/api/trpc/bad.marshal,cookie.stream?batch=1", nil)
	streamReq.Header.Set("trpc-accept", "application/jsonl")
	r.HTTPHandler("/api/trpc").ServeHTTP(wrapped, streamReq)

	if wrapped.flushed.Load() < 3 {
		t.Fatalf("expected ResponseController.Flush to flush head + 2 chunks via Unwrap(), got %d", wrapped.flushed.Load())
	}
	var streamLines []string
	sc := bufio.NewScanner(strings.NewReader(rec.Body.String()))
	for sc.Scan() {
		if l := strings.TrimSpace(sc.Text()); l != "" {
			streamLines = append(streamLines, l)
		}
	}
	if len(streamLines) != 3 {
		t.Fatalf("expected 3 JSONL lines (head + 2 chunks incl. error chunk), got %d:\n%s", len(streamLines), rec.Body.String())
	}
	var sawChunk0Err, sawChunk1Committed bool
	for _, l := range streamLines[1:] {
		dec, err := trpc.DecodeSuperJSON([]byte(l))
		if err != nil {
			t.Fatalf("decode stream line %s: %v", l, err)
		}
		arr := dec.([]any)
		idx := arr[0].(int64)
		entry := arr[2].([]any)[0].([]any)[0].(map[string]any)
		if idx == 0 {
			if errObj, ok := entry["error"].(map[string]any); ok && errObj["code"] == int64(-32603) {
				sawChunk0Err = true
			}
		} else if idx == 1 {
			data := entry["result"].(map[string]any)["data"].(map[string]any)
			if committed, _ := data["committed"].(bool); committed {
				sawChunk1Committed = true
			}
		}
	}
	if !sawChunk0Err || !sawChunk1Committed {
		t.Fatalf("JSONL stream checks failed: chunk0Err=%v chunk1Committed=%v\nbody:\n%s", sawChunk0Err, sawChunk1Committed, rec.Body.String())
	}
	hookMu.Lock()
	var sawCookieDrop bool
	for _, he := range hookErrs {
		if strings.Contains(he.Message, "SetCookie") && strings.Contains(he.Message, "committed") {
			sawCookieDrop = true
		}
	}
	hookMu.Unlock()
	if !sawCookieDrop {
		t.Fatalf("expected WithOnError notification when SetCookie dropped on committed stream")
	}

	// 5. writeTopLevelError fallback produces valid JSON on unmarshalable custom ErrorFormatter.
	badFmtRouter := trpc.NewRouter(trpc.WithErrorFormatter(func(_ *trpc.Error, _ string, shape trpc.ErrorShape) trpc.ErrorShape {
		shape.Data["bad"] = make(chan int)
		return shape
	}))
	badRec := httptest.NewRecorder()
	badFmtRouter.HTTPHandler("/api/trpc").ServeHTTP(badRec, httptest.NewRequest(http.MethodDelete, "/api/trpc/x", nil))
	if badRec.Code != http.StatusInternalServerError || !json.Valid(badRec.Body.Bytes()) {
		t.Fatalf("writeTopLevelError fallback invalid: status=%d body=%q", badRec.Code, badRec.Body.String())
	}
}
