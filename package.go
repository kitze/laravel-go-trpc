package trpc

import (
	"context"
	"strings"

	laravel "go.laravel.com"
	"go.laravel.com/config"
	"go.laravel.com/routing"
)

// Config configures the tRPC Laravel package.
type Config struct {
	// Prefix is the route prefix mounted under Laravel's API group (default: "/trpc",
	// which answers at "/api/trpc/{path...}").
	Prefix string
	// Bare mounts the tRPC handler using app.Bare instead of app.API when true
	// (useful if Prefix already includes "/api/trpc").
	Bare bool
	// Router is an optional pre-constructed Router; if nil, NewRouter() is created automatically.
	Router *Router
	// RouterOptions are passed to NewRouter when Router is nil.
	RouterOptions []RouterOption
	// RegisterRoutes is an optional callback invoked during Register to wire procedures onto the router.
	RegisterRoutes func(r *Router)
}

// Package integrates a tRPC v11 Router into a Laravel for Go application.
type Package struct {
	configure []func(cfg *Config)
	router    *Router
}

// New returns a Laravel package for tRPC v11.
func New(configure ...func(cfg *Config)) *Package {
	return &Package{configure: configure}
}

// Router returns the package's tRPC Router (available after Register or when configured via Config.Router).
func (p *Package) Router() *Router {
	return p.router
}

// Register installs the tRPC service and mounts the HTTP handler in Laravel.
func (p *Package) Register(app *laravel.Registrar) error {
	cfg := Config{
		Prefix: "/trpc",
	}
	for _, fn := range p.configure {
		if fn != nil {
			fn(&cfg)
		}
	}
	if cfg.Prefix == "" {
		cfg.Prefix = "/trpc"
	}
	if !strings.HasPrefix(cfg.Prefix, "/") {
		cfg.Prefix = "/" + cfg.Prefix
	}
	cfg.Prefix = strings.TrimRight(cfg.Prefix, "/")

	router := cfg.Router
	if router == nil {
		router = NewRouter(cfg.RouterOptions...)
	}
	if cfg.RegisterRoutes != nil {
		cfg.RegisterRoutes(router)
	}
	p.router = router

	app.Services(router)

	pattern := cfg.Prefix + "/{path...}"
	if cfg.Bare {
		app.Bare(func(route *routing.Router, _ *config.Config) {
			route.Handle(pattern, router.HTTPHandler(cfg.Prefix)).Name("trpc.handler")
		})
	} else {
		app.API(func(route *routing.Router, _ *config.Config) {
			route.Handle(pattern, router.HTTPHandler("/api"+cfg.Prefix)).Name("trpc.handler")
		})
	}

	return nil
}

// From retrieves the registered *Router from a Laravel request or application context.
func From(ctx context.Context) *Router {
	return laravel.ServicesOf[*Router](ctx)
}
