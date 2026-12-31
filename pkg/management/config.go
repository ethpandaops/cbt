// Package management provides management API capabilities with optional
// authentication for the CBT engine.
package management

import (
	"errors"
	"fmt"
	"net/url"
	"time"

	"github.com/coreos/go-oidc/v3/oidc"
)

var (
	// ErrGitHubClientIDRequired is returned when GitHub OAuth is configured
	// without a client ID.
	ErrGitHubClientIDRequired = errors.New("github client_id is required")
	// ErrGitHubClientSecretRequired is returned when GitHub OAuth is
	// configured without a client secret.
	ErrGitHubClientSecretRequired = errors.New(
		"github client_secret is required",
	)
	// ErrGitHubCallbackURLRequired is returned when GitHub OAuth is
	// configured without a callback URL.
	ErrGitHubCallbackURLRequired = errors.New(
		"github callback_url is required",
	)
	// ErrGitHubAuthorizationRequired is returned when GitHub OAuth is
	// configured without org or allowed_users.
	ErrGitHubAuthorizationRequired = errors.New(
		"github requires at least one of org or allowed_users",
	)
	// ErrOIDCIssuerURLRequired is returned when OIDC is configured without
	// an issuer URL.
	ErrOIDCIssuerURLRequired = errors.New("oidc issuer_url is required")
	// ErrOIDCClientIDRequired is returned when OIDC is configured without a
	// client ID.
	ErrOIDCClientIDRequired = errors.New("oidc client_id is required")
	// ErrOIDCCallbackURLRequired is returned when OIDC is configured without
	// a full callback URL.
	ErrOIDCCallbackURLRequired = errors.New("oidc callback_url must be a full URL")
	// ErrOIDCAllowedGroupsRequired is returned when OIDC is configured
	// without allowed_groups.
	ErrOIDCAllowedGroupsRequired = errors.New("oidc allowed_groups is required")
)

// Authentication method names.
const (
	authModePassword = "password"
	authModeGitHub   = "github"
	authModeOIDC     = "oidc"
)

const defaultSessionTTL = 24 * time.Hour

// Config represents the management API configuration.
type Config struct {
	Enabled bool       `yaml:"enabled"`
	Auth    AuthConfig `yaml:"auth"`
}

// AuthConfig holds authentication configuration for the management API.
type AuthConfig struct {
	// Password is a simple bearer token. Empty means disabled.
	Password string `yaml:"password"` //nolint:gosec // configuration field name is intentional.
	// GitHub holds GitHub OAuth configuration. Nil means disabled.
	GitHub *GitHubConfig `yaml:"github"`
	// OIDC holds OpenID Connect configuration. Nil means disabled.
	OIDC *OIDCConfig `yaml:"oidc"`
}

// GitHubConfig holds GitHub OAuth flow configuration.
type GitHubConfig struct {
	ClientID     string        `yaml:"client_id"`
	ClientSecret string        `yaml:"client_secret"` //nolint:gosec // configuration field name is intentional.
	CallbackURL  string        `yaml:"callback_url"`
	Org          string        `yaml:"org"`
	AllowedUsers []string      `yaml:"allowed_users"`
	SessionTTL   time.Duration `yaml:"session_ttl"`
}

// OIDCConfig holds OpenID Connect sign-in configuration. Only people signed in
// with OIDC see private models.
type OIDCConfig struct {
	IssuerURL string `yaml:"issuer_url"`
	ClientID  string `yaml:"client_id"`
	// ClientSecret is empty for a public client. Sign-in always uses PKCE.
	ClientSecret string `yaml:"client_secret"` //nolint:gosec // configuration field name is intentional.
	CallbackURL  string `yaml:"callback_url"`
	// Scopes to request (default: openid, profile).
	Scopes []string `yaml:"scopes"`
	// GroupsClaim names the claim with a person's groups (default: groups).
	GroupsClaim string `yaml:"groups_claim"`
	// AllowedGroups lists the groups that may sign in. One is enough.
	AllowedGroups []string      `yaml:"allowed_groups"`
	SessionTTL    time.Duration `yaml:"session_ttl"`

	callback *url.URL
}

// PasswordEnabled reports whether password authentication is configured.
func (c *AuthConfig) PasswordEnabled() bool {
	return c.Password != ""
}

// GitHubEnabled reports whether GitHub OAuth authentication is configured.
func (c *AuthConfig) GitHubEnabled() bool {
	return c.GitHub != nil && c.GitHub.ClientID != ""
}

// OIDCEnabled reports whether OpenID Connect sign-in is configured.
func (c *AuthConfig) OIDCEnabled() bool {
	return c.OIDC != nil
}

// AuthRequired reports whether any authentication method is configured.
func (c *AuthConfig) AuthRequired() bool {
	return c.PasswordEnabled() || c.GitHubEnabled() || c.OIDCEnabled()
}

// Methods returns the list of enabled authentication method names.
func (c *AuthConfig) Methods() []string {
	methods := make([]string, 0, 3)

	if c.PasswordEnabled() {
		methods = append(methods, authModePassword)
	}

	if c.GitHubEnabled() {
		methods = append(methods, authModeGitHub)
	}

	if c.OIDCEnabled() {
		methods = append(methods, authModeOIDC)
	}

	return methods
}

// Validate validates the management configuration.
func (c *Config) Validate() error {
	if !c.Enabled {
		return nil
	}

	return c.Auth.Validate()
}

// Validate validates the authentication configuration.
func (c *AuthConfig) Validate() error {
	if c.GitHub != nil {
		if err := c.GitHub.Validate(); err != nil {
			return fmt.Errorf("github auth: %w", err)
		}
	}

	if c.OIDC != nil {
		if err := c.OIDC.Validate(); err != nil {
			return fmt.Errorf("oidc auth: %w", err)
		}
	}

	return nil
}

// Validate validates the GitHub OAuth configuration.
func (c *GitHubConfig) Validate() error {
	if c.ClientID == "" {
		return ErrGitHubClientIDRequired
	}

	if c.ClientSecret == "" {
		return ErrGitHubClientSecretRequired
	}

	if c.CallbackURL == "" {
		return ErrGitHubCallbackURLRequired
	}

	if c.Org == "" && len(c.AllowedUsers) == 0 {
		return ErrGitHubAuthorizationRequired
	}

	// Default session TTL to 24h if not set.
	if c.SessionTTL == 0 {
		c.SessionTTL = defaultSessionTTL
	}

	return nil
}

// Validate validates the OpenID Connect configuration and fills in defaults.
func (c *OIDCConfig) Validate() error {
	if c.IssuerURL == "" {
		return ErrOIDCIssuerURLRequired
	}

	if c.ClientID == "" {
		return ErrOIDCClientIDRequired
	}

	callback, err := url.Parse(c.CallbackURL)
	if err != nil || callback.Host == "" {
		return ErrOIDCCallbackURLRequired
	}

	c.callback = callback

	if len(c.AllowedGroups) == 0 {
		return ErrOIDCAllowedGroupsRequired
	}

	if len(c.Scopes) == 0 {
		c.Scopes = []string{oidc.ScopeOpenID, "profile"}
	}

	if c.GroupsClaim == "" {
		c.GroupsClaim = "groups"
	}

	if c.SessionTTL == 0 {
		c.SessionTTL = defaultSessionTTL
	}

	return nil
}
