package management

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/ethpandaops/cbt/internal/testutil"
	"github.com/ethpandaops/cbt/internal/testutil/adminfake"
	"github.com/ethpandaops/cbt/internal/testutil/coordinatorfake"
	"github.com/ethpandaops/cbt/pkg/admin"
	"github.com/ethpandaops/cbt/pkg/models"
	"github.com/ethpandaops/cbt/pkg/models/transformation"
	"github.com/ethpandaops/cbt/pkg/models/visibility"
	"github.com/go-jose/go-jose/v4"
	"github.com/go-jose/go-jose/v4/jwt"
	"github.com/gofiber/fiber/v3"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
)

const oidcCallback = "https://cbt.example/api/v1/auth/oidc/callback"

// oidcProvider is an OpenID Connect provider that signs in whoever its claims describe.
type oidcProvider struct {
	*httptest.Server

	claims    map[string]any // Added to a valid ID token, replacing its own claims
	userInfo  map[string]any
	challenge string // From the authorization request
	nonce     string
	down      bool
}

func newOIDCProvider(t *testing.T) *oidcProvider {
	t.Helper()

	key, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)

	signer, err := jose.NewSigner(jose.SigningKey{Algorithm: jose.RS256, Key: key}, (&jose.SignerOptions{}).WithHeader("kid", "k"))
	require.NoError(t, err)

	p := &oidcProvider{}
	respond := func(body any) http.HandlerFunc {
		return func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(body)
		}
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/.well-known/openid-configuration", func(w http.ResponseWriter, r *http.Request) {
		if p.down {
			http.Error(w, "down", http.StatusServiceUnavailable)

			return
		}

		respond(map[string]any{
			"issuer":                                p.URL,
			"authorization_endpoint":                p.URL + "/authorize",
			"token_endpoint":                        p.URL + "/token",
			"userinfo_endpoint":                     p.URL + "/userinfo",
			"jwks_uri":                              p.URL + "/jwks",
			"id_token_signing_alg_values_supported": []string{"RS256"},
		})(w, r)
	})
	mux.HandleFunc("/jwks", respond(jose.JSONWebKeySet{Keys: []jose.JSONWebKey{{Key: key.Public(), KeyID: "k", Algorithm: "RS256", Use: "sig"}}}))
	mux.HandleFunc("/userinfo", func(w http.ResponseWriter, r *http.Request) { respond(p.userInfo)(w, r) })
	mux.HandleFunc("/token", func(w http.ResponseWriter, r *http.Request) {
		if generatePKCEChallenge(r.FormValue("code_verifier")) != p.challenge {
			http.Error(w, `{"error":"invalid_grant"}`, http.StatusBadRequest)

			return
		}

		claims := map[string]any{
			"iss": p.URL, "aud": "cbt", "sub": "user-1", "nonce": p.nonce,
			"iat": time.Now().Unix(), "exp": time.Now().Add(time.Hour).Unix(),
			"preferred_username": "ada",
		}

		for name, value := range p.claims {
			claims[name] = value
		}

		idToken, err := jwt.Signed(signer).Claims(claims).Serialize()
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)

			return
		}

		respond(map[string]any{"access_token": "at", "token_type": "Bearer", "id_token": idToken})(w, r)
	})

	p.Server = httptest.NewServer(mux)
	t.Cleanup(p.Close)

	return p
}

func oidcConfig(t *testing.T, issuer string) *OIDCConfig {
	t.Helper()

	cfg := &OIDCConfig{
		IssuerURL: issuer, ClientID: "cbt", CallbackURL: oidcCallback,
		AllowedGroups: []string{"core", "admins"}, SessionTTL: 8 * time.Hour,
	}
	require.NoError(t, cfg.Validate())

	return cfg
}

// newAuthApp serves the management routes over one public and one private model.
func newAuthApp(t *testing.T, auth *AuthConfig, client *redis.Client) *fiber.App {
	t.Helper()

	dag := &testutil.FakeDAGReader{TransformationByID: map[string]models.Transformation{
		"db.open": &testutil.FakeTransformation{ID: "db.open"},
		"db.secret": &testutil.FakeTransformation{
			ID: "db.secret", Config: transformation.Config{Visibility: visibility.Private},
		},
	}}

	svc := NewService(&Config{Enabled: true, Auth: *auth}, &adminfake.FakeAdminService{
		ConfigOverrides: []admin.ConfigOverride{{ModelID: "db.open"}, {ModelID: "db.secret"}, {ModelID: "db.removed"}},
	}, &testutil.FakeModelsService{DAG: dag}, &coordinatorfake.FakeCoordinator{}, client, testLogger())

	app := fiber.New()
	svc.RegisterRoutes(app.Group("/api/v1"))

	return app
}

type answer struct {
	status   int
	location string
	cookies  []*http.Cookie
}

func get(t *testing.T, app *fiber.App, target string, cookies ...*http.Cookie) answer {
	t.Helper()

	req := httptest.NewRequest(http.MethodGet, target, http.NoBody)
	for _, cookie := range cookies {
		req.AddCookie(cookie)
	}

	resp, err := app.Test(req, fiber.TestConfig{Timeout: 10 * time.Second})
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())

	return answer{status: resp.StatusCode, location: resp.Header.Get("Location"), cookies: resp.Cookies()}
}

func (a answer) cookie(name string) *http.Cookie {
	for _, c := range a.cookies {
		if c.Name == name {
			return c
		}
	}

	return nil
}

// authorize starts a sign-in and returns the callback URL the provider would redirect to, and the
// browser's state cookie.
func (p *oidcProvider) authorize(t *testing.T, app *fiber.App) (string, *http.Cookie) {
	t.Helper()

	resp := get(t, app, "https://cbt.example/api/v1/auth/oidc/login")
	location, err := url.Parse(resp.location)
	require.NoError(t, err)
	require.Equal(t, "/authorize", location.Path)

	query := location.Query()
	require.Equal(t, "S256", query.Get("code_challenge_method"))
	require.Equal(t, oidcCallback, query.Get("redirect_uri"))
	require.Contains(t, strings.Fields(query.Get("scope")), "openid")

	p.challenge, p.nonce = query.Get("code_challenge"), query.Get("nonce")

	state := resp.cookie(oidcStateCookieName)
	require.NotNil(t, state)
	require.True(t, state.HttpOnly && state.Secure)
	require.Equal(t, "/api/v1/auth/oidc/", state.Path)

	return oidcCallback + "?code=c&state=" + query.Get("state"), state
}

func TestOIDCSignIn(t *testing.T) {
	tests := []struct {
		name      string
		claims    map[string]any
		userInfo  map[string]any
		config    func(cfg *OIDCConfig)
		wantError string
	}{
		{name: "in an allowed group", claims: map[string]any{"groups": []string{"other", "admins"}}},
		{name: "groups as one string", claims: map[string]any{"groups": "core"}},
		{
			name: "another claim", claims: map[string]any{"hd": "example.com"},
			config: func(cfg *OIDCConfig) { cfg.GroupsClaim, cfg.AllowedGroups = "hd", []string{"example.com"} },
		},
		{name: "groups from userinfo", userInfo: map[string]any{"sub": "user-1", "groups": []string{"core"}}},
		{name: "outside the groups", claims: map[string]any{"groups": []string{"other", "core-alumni"}}, wantError: "access_denied"},
		{name: "groups differ in case", claims: map[string]any{"groups": []string{"Core"}}, wantError: "access_denied"},
		{
			name: "userinfo doesn't override the token", claims: map[string]any{"groups": []string{}},
			userInfo: map[string]any{"sub": "user-1", "groups": []string{"core"}}, wantError: "access_denied",
		},
		{name: "no groups anywhere", userInfo: map[string]any{"sub": "user-1"}, wantError: "access_denied"},
		{name: "groups that are not strings", claims: map[string]any{"groups": []any{1, nil}}, wantError: "access_denied"},
		{name: "userinfo of someone else", userInfo: map[string]any{"sub": "user-2", "groups": []string{"core"}}, wantError: "server_error"},
		{name: "another sign-in's token", claims: map[string]any{"groups": []string{"core"}, "nonce": "other"}, wantError: "server_error"},
		{name: "another client's token", claims: map[string]any{"groups": []string{"core"}, "aud": "other"}, wantError: "server_error"},
		{name: "another issuer's token", claims: map[string]any{"groups": []string{"core"}, "iss": "https://other"}, wantError: "server_error"},
		{name: "expired token", claims: map[string]any{"groups": []string{"core"}, "exp": 1}, wantError: "server_error"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			provider := newOIDCProvider(t)
			provider.claims, provider.userInfo = tt.claims, tt.userInfo

			cfg := oidcConfig(t, provider.URL)
			if tt.config != nil {
				tt.config(cfg)
			}

			mr, client := testutil.NewMiniredisClient(t)
			app := newAuthApp(t, &AuthConfig{OIDC: cfg}, client)

			callback, state := provider.authorize(t, app)
			resp := get(t, app, callback, state)
			location, err := url.Parse(resp.location)
			require.NoError(t, err)
			require.Equal(t, tt.wantError, location.Query().Get("error"))

			session := resp.cookie(sessionCookieName)
			if tt.wantError != "" {
				require.Nil(t, session)

				return
			}

			require.True(t, session.HttpOnly && session.Secure)
			require.Equal(t, 8*60*60, session.MaxAge)
			require.Equal(t, 8*time.Hour, mr.TTL(sessionKeyPrefix+session.Value))
			require.Equal(t, http.StatusOK, get(t, app, "/api/v1/admin/models/db.secret/config-override", session).status)

			// The code and state work once.
			require.Contains(t, get(t, app, callback, state).location, "invalid_grant")

			mr.FastForward(8*time.Hour + time.Second)
			require.Equal(t, http.StatusUnauthorized, get(t, app, "/api/v1/admin/models/db.open/config-override", session).status)
		})
	}
}

func TestOIDCCallbackNeedsTheBrowserThatStarted(t *testing.T) {
	provider := newOIDCProvider(t)
	provider.claims = map[string]any{"groups": []string{"core"}}
	_, client := testutil.NewMiniredisClient(t)
	app := newAuthApp(t, &AuthConfig{OIDC: oidcConfig(t, provider.URL)}, client)

	callback, _ := provider.authorize(t, app)
	resp := get(t, app, callback)
	require.Contains(t, resp.location, "invalid_grant")
	require.Nil(t, resp.cookie(sessionCookieName))
}

func TestOIDCLoginMovesToTheCallbackHostOnce(t *testing.T) {
	provider := newOIDCProvider(t)
	_, client := testutil.NewMiniredisClient(t)
	app := newAuthApp(t, &AuthConfig{OIDC: oidcConfig(t, provider.URL)}, client)

	location := get(t, app, "https://other.example/api/v1/auth/oidc/login").location
	require.Equal(t, "https://cbt.example/api/v1/auth/oidc/login?redirected=1", location)

	location = get(t, app, "https://other.example/api/v1/auth/oidc/login?redirected=1").location
	require.True(t, strings.HasPrefix(location, provider.URL+"/authorize"), location)
}

func TestOIDCSignInRecoversWhenTheProviderReturns(t *testing.T) {
	provider := newOIDCProvider(t)
	provider.down = true
	_, client := testutil.NewMiniredisClient(t)
	app := newAuthApp(t, &AuthConfig{OIDC: oidcConfig(t, provider.URL)}, client)

	require.Contains(t, get(t, app, "https://cbt.example/api/v1/auth/oidc/login").location, "temporarily_unavailable")

	provider.down = false
	provider.authorize(t, app)
}

// Turning a sign-in method off ends its sessions.
func TestSessionsOfADisabledMethodAreInvalid(t *testing.T) {
	_, client := testutil.NewMiniredisClient(t)
	ctx := context.Background()

	id, err := NewSessionStore(client, githubTTL).Create(ctx, &SessionData{Username: "octocat", AuthMode: authModeGitHub})
	require.NoError(t, err)

	session := &http.Cookie{Name: sessionCookieName, Value: id}
	oidcAuth := &AuthConfig{OIDC: oidcConfig(t, "https://issuer.example")}

	both := newAuthApp(t, &AuthConfig{GitHub: githubCfg(), OIDC: oidcAuth.OIDC}, client)
	require.Equal(t, http.StatusOK, get(t, both, "/api/v1/admin/models/db.open/config-override", session).status)
	require.Equal(t, http.StatusNotFound, get(t, both, "/api/v1/admin/models/db.secret/config-override", session).status)

	oidcOnly := newAuthApp(t, oidcAuth, client)
	require.Equal(t, http.StatusUnauthorized, get(t, oidcOnly, "/api/v1/admin/models/db.open/config-override", session).status)

	withPassword := newAuthApp(t, &AuthConfig{Password: "pw", OIDC: oidcAuth.OIDC}, client)
	require.Equal(t, http.StatusUnauthorized, get(t, withPassword, "/api/v1/admin/models/db.open/config-override", session).status)
}

// An override can outlive its model, which may have been private.
func TestOverridesOfRemovedModels(t *testing.T) {
	_, client := testutil.NewMiniredisClient(t)
	auth := &AuthConfig{Password: "pw", OIDC: oidcConfig(t, "https://issuer.example")}
	app := newAuthApp(t, auth, client)

	id, err := NewSessionStore(client, map[string]time.Duration{authModeOIDC: time.Hour}).
		Create(t.Context(), &SessionData{Username: "ada", AuthMode: authModeOIDC})
	require.NoError(t, err)

	request := func(method, path string, authorize func(*http.Request)) (int, string) {
		req := httptest.NewRequest(method, "/api/v1/admin"+path, http.NoBody)
		authorize(req)

		resp, err := app.Test(req)
		require.NoError(t, err)

		defer func() { _ = resp.Body.Close() }()

		body, err := io.ReadAll(resp.Body)
		require.NoError(t, err)

		return resp.StatusCode, string(body)
	}

	oidc := func(r *http.Request) { r.AddCookie(&http.Cookie{Name: sessionCookieName, Value: id}) }
	_, list := request(http.MethodGet, "/config-overrides", oidc)
	require.Contains(t, list, "db.secret")
	require.Contains(t, list, "db.removed")

	status, _ := request(http.MethodDelete, "/models/db.removed/config-override", oidc)
	require.Equal(t, http.StatusOK, status)

	password := func(r *http.Request) { r.Header.Set("Authorization", "Bearer pw") }
	_, list = request(http.MethodGet, "/config-overrides", password)
	require.Contains(t, list, "db.open")
	require.NotContains(t, list, "db.secret")
	require.NotContains(t, list, "db.removed")

	status, _ = request(http.MethodDelete, "/models/db.removed/config-override", password)
	require.Equal(t, http.StatusNotFound, status)
}

func TestOIDCConfigValidate(t *testing.T) {
	valid := func() *OIDCConfig {
		return &OIDCConfig{IssuerURL: "https://issuer.example", ClientID: "cbt", CallbackURL: oidcCallback, AllowedGroups: []string{"core"}}
	}

	cfg := valid()
	require.NoError(t, (&Config{Enabled: true, Auth: AuthConfig{OIDC: cfg}}).Validate())
	require.Equal(t, []string{"openid", "profile"}, cfg.Scopes)
	require.Equal(t, "groups", cfg.GroupsClaim)
	require.Equal(t, 24*time.Hour, cfg.SessionTTL)

	for want, change := range map[error]func(*OIDCConfig){
		ErrOIDCIssuerURLRequired:     func(c *OIDCConfig) { c.IssuerURL = "" },
		ErrOIDCClientIDRequired:      func(c *OIDCConfig) { c.ClientID = "" },
		ErrOIDCCallbackURLRequired:   func(c *OIDCConfig) { c.CallbackURL = "/api/v1/auth/oidc/callback" },
		ErrOIDCAllowedGroupsRequired: func(c *OIDCConfig) { c.AllowedGroups = nil },
	} {
		cfg := valid()
		change(cfg)
		require.ErrorIs(t, (&Config{Enabled: true, Auth: AuthConfig{OIDC: cfg}}).Validate(), want)
	}
}
