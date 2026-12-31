package management

import (
	"crypto/subtle"
	"strings"
	"time"

	"github.com/ethpandaops/cbt/pkg/admin"
	"github.com/ethpandaops/cbt/pkg/coordinator"
	"github.com/ethpandaops/cbt/pkg/models"
	"github.com/gofiber/fiber/v3"
	"github.com/redis/go-redis/v9"
	"github.com/sirupsen/logrus"
)

// FrontendConfig holds configuration injected into the frontend.
type FrontendConfig struct {
	ManagementEnabled bool     `json:"managementEnabled"`
	AuthMethods       []string `json:"authMethods"`
}

// Service defines the management service interface.
type Service interface {
	// RegisterRoutes registers management routes on the given router.
	RegisterRoutes(router fiber.Router)
	// GetFrontendConfig returns the configuration to inject into the frontend.
	GetFrontendConfig() FrontendConfig
	// SetBaseConfigProvider sets the provider for original config snapshots.
	SetBaseConfigProvider(p BaseConfigProvider)
	// VisibleDAG returns the dependency graph the request may see: all of it
	// for someone signed in with OIDC, and the public models for anyone else.
	VisibleDAG(c fiber.Ctx) models.DAGReader
}

type svc struct {
	config        *Config
	modelsService models.Service
	handlers      *Handlers
	sessionStore  *SessionStore
	githubHandler *GitHubHandler
	oidcHandler   *OIDCHandler
	log           logrus.FieldLogger
}

// NewService creates a new management Service.
func NewService(
	cfg *Config,
	adminService admin.Service,
	modelsService models.Service,
	coord coordinator.Service,
	redisClient *redis.Client,
	log logrus.FieldLogger,
) Service {
	l := log.WithField("component", "management")
	handlers := NewHandlers(adminService, modelsService, coord, l)

	s := &svc{
		config:        cfg,
		modelsService: modelsService,
		handlers:      handlers,
		log:           l,
	}

	handlers.seesPrivate = s.seesPrivate

	sessionTTLs := make(map[string]time.Duration, 2)
	if cfg.Auth.GitHubEnabled() {
		sessionTTLs[authModeGitHub] = cfg.Auth.GitHub.SessionTTL
	}

	if cfg.Auth.OIDCEnabled() {
		sessionTTLs[authModeOIDC] = cfg.Auth.OIDC.SessionTTL
	}

	if len(sessionTTLs) > 0 {
		s.sessionStore = NewSessionStore(redisClient, sessionTTLs)
	}

	// Set up GitHub OAuth if configured.
	if cfg.Auth.GitHubEnabled() {
		s.githubHandler = NewGitHubHandler(
			cfg.Auth.GitHub, redisClient, s.sessionStore, l,
		)
	}

	if cfg.Auth.OIDCEnabled() {
		s.oidcHandler = NewOIDCHandler(cfg.Auth.OIDC, redisClient, s.sessionStore, l)
	}

	return s
}

// SetBaseConfigProvider sets the provider for original config snapshots.
func (s *svc) SetBaseConfigProvider(p BaseConfigProvider) {
	s.handlers.SetBaseConfigProvider(p)
}

// VisibleDAG returns the dependency graph the request may see.
func (s *svc) VisibleDAG(c fiber.Ctx) models.DAGReader {
	if s.seesPrivate(c) {
		return s.modelsService.GetDAG()
	}

	return models.PublicDAG(s.modelsService.GetDAG())
}

func (s *svc) seesPrivate(c fiber.Ctx) bool {
	session := s.session(c)

	return session != nil && session.AuthMode == authModeOIDC
}

// GetFrontendConfig returns the management configuration for the frontend.
func (s *svc) GetFrontendConfig() FrontendConfig {
	return FrontendConfig{
		ManagementEnabled: s.config.Enabled,
		AuthMethods:       s.config.Auth.Methods(),
	}
}

// RegisterRoutes registers all management-related routes.
func (s *svc) RegisterRoutes(router fiber.Router) {
	// Auth status endpoint (always public).
	router.Get("/auth/session", s.handleAuthSession)
	// Public read for model override status/config (write operations remain under /admin).
	router.Get("/models/:id/config-override", s.handlers.RequireVisibleModel, s.handlers.GetConfigOverride)

	// GitHub OAuth routes.
	if s.config.Auth.GitHubEnabled() {
		router.Get("/auth/github/login", s.githubHandler.HandleLogin)
		router.Get(
			"/auth/github/callback", s.githubHandler.HandleCallback,
		)
	}

	if s.config.Auth.OIDCEnabled() {
		router.Get("/auth/oidc/login", s.oidcHandler.HandleLogin)
		router.Get("/auth/oidc/callback", s.oidcHandler.HandleCallback)
	}

	if s.sessionStore != nil {
		router.Post("/auth/logout", LogoutHandler(s.sessionStore, s.log))
	}

	// Admin routes with auth middleware (if any).
	adminGroup := router.Group("/admin")

	if mw := s.buildAuthMiddleware(); mw != nil {
		adminGroup.Use(mw)
	}

	modelGroup := adminGroup.Group("/models/:id", s.handlers.RequireVisibleModel)

	modelGroup.Post("/delete-period", s.handlers.DeletePeriod)
	modelGroup.Post("/consolidate", s.handlers.Consolidate)
	modelGroup.Put("/bounds", s.handlers.UpdateBounds)
	modelGroup.Delete("/bounds", s.handlers.DeleteBounds)
	modelGroup.Post("/refresh-bounds", s.handlers.TriggerRefreshBounds)
	modelGroup.Post("/run-now", s.handlers.TriggerScheduledRun)

	// Config override routes
	modelGroup.Get("/config-override", s.handlers.GetConfigOverride)
	modelGroup.Put("/config-override", s.handlers.SetConfigOverride)
	modelGroup.Delete("/config-override", s.handlers.DeleteConfigOverride)
	adminGroup.Get("/config-overrides", s.handlers.ListConfigOverrides)
	adminGroup.Delete("/config-overrides", s.handlers.ClearAllConfigOverrides)
}

// handleAuthSession returns the current authentication status.
func (s *svc) handleAuthSession(c fiber.Ctx) error {
	methods := s.config.Auth.Methods()

	response := fiber.Map{
		"management_enabled": true,
		"auth_methods":       methods,
	}

	// No auth configured — always authenticated.
	if !s.config.Auth.AuthRequired() {
		response["authenticated"] = true

		return c.JSON(response)
	}

	if s.checkPasswordAuth(c) {
		response["authenticated"] = true

		return c.JSON(response)
	}

	if session := s.session(c); session != nil {
		response["authenticated"] = true
		response["username"] = session.Username

		return c.JSON(response)
	}

	response["authenticated"] = false

	return c.JSON(response)
}

// checkPasswordAuth validates a Bearer token from the Authorization header.
func (s *svc) checkPasswordAuth(c fiber.Ctx) bool {
	if !s.config.Auth.PasswordEnabled() {
		return false
	}

	auth := c.Get("Authorization")
	if auth == "" {
		return false
	}

	token, found := strings.CutPrefix(auth, "Bearer ")
	if !found {
		return false
	}

	return subtle.ConstantTimeCompare(
		[]byte(token), []byte(s.config.Auth.Password),
	) == 1
}

// session returns the request's session, or nil when it has no valid one or
// the lookup fails.
func (s *svc) session(c fiber.Ctx) *SessionData {
	sessionID := c.Cookies(sessionCookieName)
	if s.sessionStore == nil || sessionID == "" {
		return nil
	}

	data, err := s.sessionStore.Get(c.Context(), sessionID)
	if err != nil {
		s.log.WithError(err).Warn("Failed to look up session")

		return nil
	}

	return data
}

// buildAuthMiddleware returns the appropriate auth middleware based on config,
// or nil if no auth is required.
func (s *svc) buildAuthMiddleware() fiber.Handler {
	passwordEnabled := s.config.Auth.PasswordEnabled()
	sessionsEnabled := s.sessionStore != nil

	switch {
	case passwordEnabled && sessionsEnabled:
		return CombinedAuthMiddleware(
			s.config.Auth.Password, s.sessionStore,
		)
	case passwordEnabled:
		return PasswordAuthMiddleware(s.config.Auth.Password)
	case sessionsEnabled:
		return SessionAuthMiddleware(s.sessionStore)
	default:
		return nil
	}
}
