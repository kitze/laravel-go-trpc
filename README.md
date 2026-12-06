# laravel-go-trpc

[![Go Reference](https://pkg.go.dev/badge/github.com/kitze/laravel-go-trpc.svg)](https://pkg.go.dev/github.com/kitze/laravel-go-trpc)
[![Go](https://img.shields.io/badge/Go-1.27+-00ADD8?logo=go&logoColor=white)](https://go.dev)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

Pure-Go tRPC v11 server with HTTP Batch, unstable_httpBatchStreamLink (application/jsonl), and SuperJSON codec verified against @trpc/client v11 for Laravel for Go.

Built for [Laravel for Go (`go.laravel.com`)](https://go.laravel.com).

## Installation

```bash
go get github.com/kitze/laravel-go-trpc
```

## Key Features

- Full tRPC v11 wire protocol: single calls, `httpBatchLink` JSON arrays, and `unstable_httpBatchStreamLink` (`application/jsonl`) streaming batches.
- Native SuperJSON encoder/decoder supporting `Date`, `BigInt`, `undefined`, `Map`, `Set`, and escaped dotted keys.
- Generic typed procedure helpers (`QueryTyped`, `MutationTyped`), nested router groups, middleware, and spec-accurate `TRPCClientError` shapes.
- Wire-compatibility tested end-to-end against real `@trpc/client` v11.17.0 and `superjson` v2.2.6.

## Quick Start

Register the package in your Laravel for Go `bootstrap/app.go`:

```go
package bootstrap

import (
	"github.com/kitze/laravel-go-trpc"
	laravel "go.laravel.com"
)

func Options() laravel.Options {
	return laravel.Options{
		Packages: []laravel.Package{
			trpc.New(func(c *trpc.Config) {
				c.Prefix = "/trpc"
				c.RegisterRoutes = func(r *trpc.Router) {
					r.Query("health.check", func(ctx *trpc.Context) (any, error) {
						return map[string]any{"ok": true}, nil
					})
				}
			}),
		},
	}
}
```

## Verification

```bash
go vet ./...
go test -race -count=1 ./...
```

## License

MIT — see [LICENSE](LICENSE).
