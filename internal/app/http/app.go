package httpapp

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/TzimmesTeam/control-plane/internal/config"
)

type Routes interface{ Register(gin.IRouter) }
type ReadinessCheck func(context.Context) error
type App struct{ server *http.Server }

func New(log *slog.Logger, cfg config.HTTP, routes Routes, checks map[string]ReadinessCheck) *App {
	gin.SetMode(gin.ReleaseMode)
	engine := gin.New()
	engine.Use(func(c *gin.Context) {
		defer func() {
			if value := recover(); value != nil {
				if cause, ok := value.(error); ok && errors.Is(cause, http.ErrAbortHandler) {
					panic(value)
				}
				log.Error("HTTP panic", "panic", value)
				c.AbortWithStatusJSON(http.StatusInternalServerError, gin.H{"error": "internal error"})
			}
		}()
		c.Next()
	})
	routes.Register(engine)
	engine.GET("/healthz", func(c *gin.Context) { c.Status(http.StatusOK) })
	ready := readinessHandler{log: log, checks: checks}
	engine.GET("/readyz", ready.serve)
	return &App{server: &http.Server{Addr: fmt.Sprintf(":%d", cfg.Port), Handler: engine, ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 10 * time.Second, WriteTimeout: 30 * time.Second, IdleTimeout: time.Minute}}
}

type readinessHandler struct {
	log    *slog.Logger
	checks map[string]ReadinessCheck
}

func (h readinessHandler) serve(c *gin.Context) {
	ctx, cancel := context.WithTimeout(c.Request.Context(), 2*time.Second)
	defer cancel()
	for name, check := range h.checks {
		if err := check(ctx); err != nil {
			h.log.Warn("dependency not ready", "dependency", name, "error", err)
			c.Status(http.StatusServiceUnavailable)
			return
		}
	}
	c.Status(http.StatusOK)
}
func (a *App) Run() error {
	err := a.server.ListenAndServe()
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}
func (a *App) Stop(ctx context.Context) error {
	if err := a.server.Shutdown(ctx); err != nil {
		return errors.Join(err, a.server.Close())
	}
	return nil
}
