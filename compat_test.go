package trpc_test

import (
	"context"
	"math/big"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/kitze/laravel-go-trpc"
)

// TestRealTRPCClientV11WireCompatibility spins up our pure-Go trpc.Router and runs the REAL
// `@trpc/client` v11.17.0 + `superjson` v2.2.6 (matching Tinkerer Club's exact `browser-transport.ts`:
// `splitLink` + `unstable_httpBatchStreamLink` + `methodOverride: "POST"` + `httpBatchLink` + `httpLink`)
// against it via Node.js to prove 100% wire-level compatibility!
func TestRealTRPCClientV11WireCompatibility(t *testing.T) {
	nodePath, err := exec.LookPath("node")
	if err != nil {
		t.Skip("node not installed")
	}
	trpcNodeModules := os.Getenv("TRPC_NODE_MODULES")
	if trpcNodeModules == "" {
		if home, err := os.UserHomeDir(); err == nil {
			trpcNodeModules = filepath.Join(home, "code", "mine", "tinkerers-platform-final", "packages", "trpc", "node_modules")
		}
	}
	if _, err := os.Stat(filepath.Join(trpcNodeModules, "@trpc", "client", "package.json")); err != nil {
		t.Skipf("@trpc/client not found at %s", trpcNodeModules)
	}

	refTime := time.Date(2026, 12, 5, 18, 45, 30, 500000000, time.UTC)
	bigNum, _ := new(big.Int).SetString("123456789012345678901234567890", 10)

	r := trpc.NewRouter()

	r.Query("health.check", func(c *trpc.Context) (any, error) {
		return map[string]any{
			"ok":        true,
			"timestamp": refTime,
		}, nil
	})

	type PostItem struct {
		ID        string     `json:"id"`
		Title     string     `json:"title"`
		CreatedAt time.Time  `json:"createdAt"`
		EditedAt  *time.Time `json:"editedAt"`
		BigScore  *big.Int   `json:"bigScore"`
		Tags      []string   `json:"tags"`
	}

	type TimelineInput struct {
		Limit  int        `json:"limit"`
		Since  *time.Time `json:"since"`
		Cursor *string    `json:"cursor"`
	}

	trpc.QueryTyped(r, "post.timeline", func(c *trpc.Context, in TimelineInput) (map[string]any, error) {
		if in.Limit <= 0 {
			in.Limit = 10
		}
		var sinceEcho *time.Time
		if in.Since != nil {
			sinceEcho = in.Since
		}
		return map[string]any{
			"items": []PostItem{
				{
					ID:        "post_1",
					Title:     "Hello from Go tRPC v11",
					CreatedAt: refTime,
					EditedAt:  nil,
					BigScore:  bigNum,
					Tags:      []string{"go", "laravel"},
				},
			},
			"limit":      in.Limit,
			"sinceEcho":  sinceEcho,
			"nextCursor": trpc.Undefined{},
			"dotted": map[string]any{
				"key.with.dots": refTime,
			},
		}, nil
	})

	// Matches Tinkerer Club's splitLink methodOverride: "POST" route!
	type LevelsInput struct {
		UserIDs []string `json:"userIds"`
	}
	trpc.QueryTyped(r, "leaderboard.levelsForUsers", func(c *trpc.Context, in LevelsInput) (map[string]any, error) {
		if c.Request().Method != "POST" {
			return nil, trpc.BadRequest("expected POST methodOverride")
		}
		levels := make(map[string]int, len(in.UserIDs))
		for i, id := range in.UserIDs {
			levels[id] = i + 1
		}
		return map[string]any{
			"levels":    levels,
			"updatedAt": refTime,
		}, nil
	})

	r.Query("auth.secret", func(c *trpc.Context) (any, error) {
		return nil, trpc.Unauthorized("Must be logged in").WithData("reason", "no_session")
	})

	type CreatePostInput struct {
		Title     string    `json:"title"`
		PublishAt time.Time `json:"publishAt"`
		Points    *big.Int  `json:"points"`
	}
	trpc.MutationTyped(r, "post.create", func(c *trpc.Context, in CreatePostInput) (map[string]any, error) {
		if in.Title == "" {
			return nil, trpc.BadRequest("title required")
		}
		return map[string]any{
			"id":        "new_post_42",
			"title":     in.Title,
			"publishAt": in.PublishAt,
			"points":    in.Points,
		}, nil
	})

	srv := httptest.NewServer(r.HTTPHandler("/api/trpc"))
	defer srv.Close()

	script := `
import assert from "node:assert/strict";
import { createRequire } from "node:module";
import { pathToFileURL } from "node:url";

const nm = process.env.TRPC_NM;
const trpcClient = await import(pathToFileURL(nm + "/@trpc/client/dist/index.mjs").href);
const superjsonMod = await import(pathToFileURL(nm + "/superjson/dist/index.js").href);
const superjson = superjsonMod.default;
const {
  createTRPCUntypedClient,
  unstable_httpBatchStreamLink,
  httpBatchLink,
  httpLink,
  splitLink,
  TRPCClientError,
} = trpcClient;

const url = process.env.TRPC_URL;

// 1. Exact Tinkerer Club browser-transport.ts setup: splitLink + unstable_httpBatchStreamLink + methodOverride POST + superjson!
const streamOptions = {
  url,
  transformer: superjson,
  headers: { "x-trpc-source": "nextjs-react" },
};
const streamClient = createTRPCUntypedClient({
  links: [
    splitLink({
      condition: (op) => op.path === "leaderboard.levelsForUsers",
      true: unstable_httpBatchStreamLink({ ...streamOptions, methodOverride: "POST", maxItems: 1 }),
      false: unstable_httpBatchStreamLink({ ...streamOptions, maxURLLength: 8000 }),
    }),
  ],
});

// Fire a real concurrent batch of 3 queries (2 succeed + 1 UNAUTHORIZED error) + 1 POST-overridden query!
const sinceDate = new Date("2026-01-15T10:20:30.000Z");
const [healthRes, timelineRes, secretErr, levelsRes] = await Promise.all([
  streamClient.query("health.check"),
  streamClient.query("post.timeline", { limit: 25, since: sinceDate, cursor: undefined }),
  streamClient.query("auth.secret").then(
    () => { throw new Error("expected UNAUTHORIZED"); },
    (err) => err
  ),
  streamClient.query("leaderboard.levelsForUsers", { userIds: ["u1", "u2", "u3"] }),
]);

assert.equal(healthRes.ok, true);
assert.ok(healthRes.timestamp instanceof Date, "health.timestamp must be JS Date");
assert.equal(healthRes.timestamp.toISOString(), "2026-12-05T18:45:30.500Z");

assert.equal(timelineRes.limit, 25);
assert.ok(timelineRes.sinceEcho instanceof Date, "sinceEcho must round-trip as JS Date");
assert.equal(timelineRes.sinceEcho.toISOString(), sinceDate.toISOString());
assert.equal(timelineRes.nextCursor, undefined, "trpc.Undefined must decode as JS undefined");
assert.equal(timelineRes.items.length, 1);
assert.ok(timelineRes.items[0].createdAt instanceof Date);
assert.equal(timelineRes.items[0].editedAt, null);
assert.equal(typeof timelineRes.items[0].bigScore, "bigint");
assert.equal(timelineRes.items[0].bigScore, 123456789012345678901234567890n);
assert.ok(timelineRes.dotted["key.with.dots"] instanceof Date);

assert.ok(secretErr instanceof TRPCClientError, "must be TRPCClientError");
assert.equal(secretErr.message, "Must be logged in");
assert.equal(secretErr.data.code, "UNAUTHORIZED");
assert.equal(secretErr.data.httpStatus, 401);
assert.equal(secretErr.data.path, "auth.secret");
assert.equal(secretErr.data.reason, "no_session");

assert.deepEqual(levelsRes.levels, { u1: 1, u2: 2, u3: 3 });
assert.ok(levelsRes.updatedAt instanceof Date);

// Streaming mutation with Date + BigInt round-trip
const publishAt = new Date("2026-12-25T09:00:00.250Z");
const created = await streamClient.mutation("post.create", {
  title: "Streamed Mutation",
  publishAt,
  points: 9007199254740999n,
});
assert.equal(created.id, "new_post_42");
assert.equal(created.title, "Streamed Mutation");
assert.ok(created.publishAt instanceof Date);
assert.equal(created.publishAt.toISOString(), publishAt.toISOString());
assert.equal(created.points, 9007199254740999n);

// 2. Standard httpBatchLink (non-streaming batch JSON array)
const batchClient = createTRPCUntypedClient({
  links: [httpBatchLink({ url, transformer: superjson })],
});
const [bHealth, bTimeline, bSecretErr] = await Promise.all([
  batchClient.query("health.check"),
  batchClient.query("post.timeline", { limit: 5 }),
  batchClient.query("auth.secret").catch((e) => e),
]);
assert.equal(bHealth.ok, true);
assert.ok(bHealth.timestamp instanceof Date);
assert.equal(bTimeline.limit, 5);
assert.ok(bSecretErr instanceof TRPCClientError);
assert.equal(bSecretErr.data.code, "UNAUTHORIZED");

// 3. Single httpLink (batch!=1)
const singleClient = createTRPCUntypedClient({
  links: [httpLink({ url, transformer: superjson })],
});
const sHealth = await singleClient.query("health.check");
assert.equal(sHealth.ok, true);
assert.ok(sHealth.timestamp instanceof Date);

const sErr = await singleClient.mutation("post.create", {
  title: "",
  publishAt,
  points: 1n,
}).catch((e) => e);
assert.ok(sErr instanceof TRPCClientError);
assert.equal(sErr.data.code, "BAD_REQUEST");
assert.equal(sErr.data.httpStatus, 400);

console.log("ALL_TRPC_V11_COMPAT_CHECKS_PASSED");
`

	tmpDir := t.TempDir()
	scriptPath := filepath.Join(tmpDir, "compat.mjs")
	if err := os.WriteFile(scriptPath, []byte(script), 0o600); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, nodePath, scriptPath)
	cmd.Env = append(os.Environ(),
		"TRPC_NM="+trpcNodeModules,
		"TRPC_URL="+srv.URL+"/api/trpc",
	)
	out, err := cmd.CombinedOutput()
	if err != nil {
		if ctx.Err() == context.DeadlineExceeded {
			t.Fatalf("real @trpc/client v11 compat test TIMED OUT after 30s\nOutput:\n%s", string(out))
		}
		t.Fatalf("real @trpc/client v11 compat test FAILED: %v\nOutput:\n%s", err, string(out))
	}
	t.Logf("Node @trpc/client v11.17.0 output: %s", string(out))
}
