package management

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/coreos/go-oidc/v3/oidc"
	"github.com/gofiber/fiber/v3"
	"github.com/redis/go-redis/v9"
	"github.com/sirupsen/logrus"
	"golang.org/x/oauth2"
)

const (
	oidcStatePrefix     = "cbt:oidc_state:"
	oidcStateCookieName = "cbt_oidc_state"
	oidcRequestTimeout  = 10 * time.Second
)

var (
	// ErrMissingIDToken is returned when the provider's token response has no ID token.
	ErrMissingIDToken = errors.New("token response has no id_token")
	// ErrNonceMismatch is returned when an ID token belongs to another sign-in.
	ErrNonceMismatch = errors.New("id token nonce does not match")
	// ErrSubjectMismatch is returned when the userinfo response is about someone else.
	ErrSubjectMismatch = errors.New("userinfo subject does not match the id token")
)

// oidcStateData is what a sign-in needs again when the provider redirects back.
type oidcStateData struct {
	Verifier string `json:"verifier"`
	Nonce    string `json:"nonce"`
}

// OIDCHandler signs people in with an OpenID Connect provider.
type OIDCHandler struct {
	config       *OIDCConfig
	redisClient  *redis.Client
	sessionStore *SessionStore
	httpClient   *http.Client
	log          logrus.FieldLogger

	provider atomic.Pointer[oidc.Provider]
}

// NewOIDCHandler creates a new OIDC handler. It contacts the provider at the first sign-in, so CBT
// starts without it.
func NewOIDCHandler(
	cfg *OIDCConfig,
	redisClient *redis.Client,
	sessionStore *SessionStore,
	log logrus.FieldLogger,
) *OIDCHandler {
	return &OIDCHandler{
		config:       cfg,
		redisClient:  redisClient,
		sessionStore: sessionStore,
		httpClient:   &http.Client{Timeout: oidcRequestTimeout},
		log:          log,
	}
}

// HandleLogin redirects to the provider's sign-in page.
func (h *OIDCHandler) HandleLogin(c fiber.Ctx) error {
	// The state cookie only comes back on the callback's host, so start there. The parameter stops
	// a loop behind a proxy that rewrites the Host header.
	if c.Host() != h.config.callback.Host && c.Query("redirected") == "" {
		return c.Redirect().To(h.config.callback.ResolveReference(&url.URL{Path: "login", RawQuery: "redirected=1"}).String())
	}

	oauthConfig, _, err := h.connect(c.Context())
	if err != nil {
		h.log.WithError(err).Error("Failed to reach the OIDC provider")

		return redirectToFrontendAuthError(c, "temporarily_unavailable", "")
	}

	state := rand.Text()
	data := oidcStateData{Verifier: oauth2.GenerateVerifier(), Nonce: rand.Text()}

	raw, err := jsonMarshal(data)
	if err != nil {
		return redirectToFrontendAuthError(c, "server_error", "")
	}

	if err := h.redisClient.Set(c.Context(), oidcStatePrefix+state, raw, oauthStateTTL).Err(); err != nil {
		h.log.WithError(err).Error("Failed to store OIDC state")

		return redirectToFrontendAuthError(c, "server_error", "")
	}

	c.Cookie(h.stateCookie(state, int(oauthStateTTL.Seconds())))

	return c.Redirect().To(oauthConfig.AuthCodeURL(state, oidc.Nonce(data.Nonce), oauth2.S256ChallengeOption(data.Verifier)))
}

// HandleCallback finishes a sign-in: it checks the provider's answer, creates a session for someone
// in an allowed group, and redirects to the root.
func (h *OIDCHandler) HandleCallback(c fiber.Ctx) error {
	cookieState := c.Cookies(oidcStateCookieName)
	c.Cookie(h.stateCookie("", -1))

	if code := c.Query("error"); code != "" {
		return redirectToFrontendAuthError(c, code, c.Query("error_description"))
	}

	state, code := c.Query("state"), c.Query("code")
	if state == "" || code == "" {
		return redirectToFrontendAuthError(c, "invalid_request", "missing state or code")
	}

	if state != cookieState {
		return redirectToFrontendAuthError(c, "invalid_grant", "")
	}

	raw, err := h.redisClient.GetDel(c.Context(), oidcStatePrefix+state).Bytes()
	if err != nil {
		return redirectToFrontendAuthError(c, "invalid_grant", "")
	}

	var data oidcStateData
	if err = json.Unmarshal(raw, &data); err != nil {
		return redirectToFrontendAuthError(c, "server_error", "")
	}

	claims, err := h.exchange(c.Context(), code, &data)
	if err != nil {
		h.log.WithError(err).Error("OIDC sign-in failed")

		return redirectToFrontendAuthError(c, "server_error", "")
	}

	username := usernameFromClaims(claims)

	if !slices.ContainsFunc(stringsFromClaim(claims[h.config.GroupsClaim]), func(group string) bool {
		return slices.Contains(h.config.AllowedGroups, group)
	}) {
		h.log.WithField("username", username).Warn("OIDC user is not in an allowed group")

		return redirectToFrontendAuthError(c, "access_denied", "")
	}

	sessionID, err := h.sessionStore.Create(c.Context(), &SessionData{Username: username, AuthMode: authModeOIDC})
	if err != nil {
		h.log.WithError(err).Error("Failed to create session")

		return redirectToFrontendAuthError(c, "server_error", "")
	}

	setSessionCookie(c, sessionID, h.config.CallbackURL, h.config.SessionTTL)

	return c.Redirect().To("/")
}

// connect returns the clients for the provider, after reading its metadata the first time.
func (h *OIDCHandler) connect(ctx context.Context) (*oauth2.Config, *oidc.Provider, error) {
	provider := h.provider.Load()
	if provider == nil {
		var err error
		if provider, err = oidc.NewProvider(oidc.ClientContext(ctx, h.httpClient), h.config.IssuerURL); err != nil {
			return nil, nil, fmt.Errorf("read provider metadata: %w", err)
		}

		h.provider.Store(provider)
	}

	return &oauth2.Config{
		ClientID:     h.config.ClientID,
		ClientSecret: h.config.ClientSecret,
		RedirectURL:  h.config.CallbackURL,
		Scopes:       h.config.Scopes,
		Endpoint:     provider.Endpoint(),
	}, provider, nil
}

// exchange trades the code for an ID token and returns its verified claims. When the token has no
// groups claim, it adds the claims from the userinfo endpoint, where some providers put groups.
func (h *OIDCHandler) exchange(ctx context.Context, code string, data *oidcStateData) (map[string]any, error) {
	ctx = oidc.ClientContext(ctx, h.httpClient)

	oauthConfig, provider, err := h.connect(ctx)
	if err != nil {
		return nil, err
	}

	token, err := oauthConfig.Exchange(ctx, code, oauth2.VerifierOption(data.Verifier))
	if err != nil {
		return nil, fmt.Errorf("exchange code: %w", err)
	}

	rawIDToken, ok := token.Extra("id_token").(string)
	if !ok {
		return nil, ErrMissingIDToken
	}

	idToken, err := provider.Verifier(&oidc.Config{ClientID: h.config.ClientID}).Verify(ctx, rawIDToken)
	if err != nil {
		return nil, fmt.Errorf("verify id token: %w", err)
	}

	if idToken.Nonce != data.Nonce {
		return nil, ErrNonceMismatch
	}

	claims := make(map[string]any)
	if err = idToken.Claims(&claims); err != nil {
		return nil, fmt.Errorf("read id token claims: %w", err)
	}

	if _, ok := claims[h.config.GroupsClaim]; ok || provider.UserInfoEndpoint() == "" {
		return claims, nil
	}

	userInfo, err := provider.UserInfo(ctx, oauth2.StaticTokenSource(token))
	if err != nil {
		return nil, fmt.Errorf("read userinfo: %w", err)
	}

	if userInfo.Subject != idToken.Subject {
		return nil, ErrSubjectMismatch
	}

	if err := userInfo.Claims(&claims); err != nil {
		return nil, fmt.Errorf("read userinfo claims: %w", err)
	}

	return claims, nil
}

// stateCookie ties a sign-in to the browser that started it.
func (h *OIDCHandler) stateCookie(state string, maxAge int) *fiber.Cookie {
	return &fiber.Cookie{
		Name:     oidcStateCookieName,
		Value:    state,
		Path:     h.config.callback.ResolveReference(&url.URL{Path: "."}).Path,
		HTTPOnly: true,
		Secure:   h.config.callback.Scheme == "https",
		SameSite: fiber.CookieSameSiteLaxMode,
		MaxAge:   maxAge,
	}
}

func usernameFromClaims(claims map[string]any) string {
	for _, claim := range []string{"preferred_username", "email", "name", "sub"} {
		if value, ok := claims[claim].(string); ok && strings.TrimSpace(value) != "" {
			return value
		}
	}

	return ""
}

// stringsFromClaim reads a claim that is a list of strings, or a single one.
func stringsFromClaim(claim any) []string {
	switch value := claim.(type) {
	case string:
		return []string{value}
	case []any:
		result := make([]string, 0, len(value))

		for _, item := range value {
			if s, ok := item.(string); ok {
				result = append(result, s)
			}
		}

		return result
	default:
		return nil
	}
}
