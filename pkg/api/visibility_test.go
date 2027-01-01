package api

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/ethpandaops/cbt/internal/testutil"
	"github.com/ethpandaops/cbt/internal/testutil/adminfake"
	"github.com/ethpandaops/cbt/internal/testutil/coordinatorfake"
	"github.com/ethpandaops/cbt/pkg/admin"
	"github.com/ethpandaops/cbt/pkg/api/handlers"
	"github.com/ethpandaops/cbt/pkg/clickhouse"
	"github.com/ethpandaops/cbt/pkg/management"
	"github.com/ethpandaops/cbt/pkg/models"
	"github.com/gofiber/fiber/v3"
	"github.com/redis/go-redis/v9"
	logrustest "github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Every private model has "secret" in its name, and so does everything about it. The public model
// db.reader reads one of them, and db.secret_reader reads a public one. Only db.secret_watcher reads
// db.watched.
func visibilityModels(t *testing.T) models.Service {
	t.Helper()

	externals, transformations := t.TempDir(), t.TempDir()
	write := func(dir, table, body string) {
		require.NoError(t, os.WriteFile(filepath.Join(dir, table+".sql"), []byte("---\ntable: "+table+"\n"+body), 0o600))
	}

	external := "interval: {type: slot}\ncache: {incremental_scan_interval: 1m, full_scan_interval: 1h}\n---\nSELECT 1"
	incremental := "type: incremental\ninterval: {type: slot, max: 10}\nschedules: {forwardfill: \"@every 1m\"}\n"
	scheduled := "type: scheduled\nschedule: \"@every 1h\"\n"

	write(externals, "blocks", external)
	write(externals, "secret_blocks", "visibility: private\n"+external)
	write(transformations, "reader", incremental+"dependencies: [\"{{external}}.blocks\", \"{{external}}.secret_blocks\", [\"{{external}}.blocks\", \"{{transformation}}.secret_reader\"], [\"{{transformation}}.secret_reader\"]]\n---\nSELECT 1")
	write(transformations, "secret_reader", "visibility: private\n"+incremental+"dependencies: [\"{{external}}.blocks\"]\ntags: [secret_tag]\n---\nSELECT 'secret_sql'")
	write(transformations, "watched", incremental+"dependencies: [\"{{external}}.blocks\"]\n---\nSELECT 1")
	write(transformations, "secret_watcher", "visibility: private\n"+incremental+"dependencies: [\"{{transformation}}.watched\"]\n---\nSELECT 1")
	write(transformations, "report", scheduled+"---\nSELECT 1")
	write(transformations, "secret_report", "visibility: private\n"+scheduled+"---\nSELECT 1")
	write(transformations, "secret_disabled", "visibility: private\n"+scheduled+"---\nSELECT 1")

	log, _ := logrustest.NewNullLogger()
	disabled := false
	svc, err := models.NewService(log, &models.Config{
		External:       models.ExternalConfig{Paths: []string{externals}, DefaultDatabase: "db"},
		Transformation: models.TransformationConfig{Paths: []string{transformations}, DefaultDatabase: "db"},
		Overrides:      map[string]*models.Override{"secret_disabled": {Enabled: &disabled}},
	}, &clickhouse.Config{})
	require.NoError(t, err)
	require.NoError(t, svc.Start())

	return svc
}

// visibilityAdmin has bounds, runs and overrides for every private model, and none for db.missing.
func visibilityAdmin() *adminfake.FakeAdminService {
	private := func(id string) bool { return strings.Contains(id, "secret") }
	override := func(id string) admin.ConfigOverride {
		return admin.ConfigOverride{ModelID: id, Type: "transformation", Override: json.RawMessage(`{"tags":["secret_override"]}`)}
	}
	now := time.Now()

	return &adminfake.FakeAdminService{
		ConfigOverrides: []admin.ConfigOverride{override("db.secret_reader"), override("db.secret_disabled")},
		GetConfigOverrideFn: func(_ context.Context, id string) (*admin.ConfigOverride, error) {
			if !private(id) {
				return nil, nil
			}

			o := override(id)

			return &o, nil
		},
		GetExternalBoundsFn: func(_ context.Context, id string) (*admin.BoundsCache, error) {
			if id == "db.missing" {
				return nil, nil
			}

			return &admin.BoundsCache{ModelID: id, Min: 1, Max: 100}, nil
		},
		GetLastScheduledExecutionFn: func(context.Context, string) (*time.Time, error) { return &now, nil },
		DeletePeriodFn:              func(context.Context, string, uint64, uint64) (uint64, error) { return 1, nil },
	}
}

type viewer struct {
	auth       *management.AuthConfig // Nil turns management off
	header     string
	session    string // Sign-in method of the session cookie
	redisDown  bool
	seesSecret bool
}

func (v *viewer) app(t *testing.T) (app *fiber.App, authorize func(*http.Request)) {
	t.Helper()

	log, _ := logrustest.NewNullLogger()
	modelsService, adminService := visibilityModels(t), visibilityAdmin()
	mr, client := testutil.NewMiniredisClient(t)

	var mgmt management.Service

	if v.auth != nil {
		cfg := &management.Config{Enabled: true, Auth: *v.auth}
		require.NoError(t, cfg.Validate())

		mgmt = management.NewService(cfg, adminService, modelsService, &coordinatorfake.FakeCoordinator{}, client, log)
	}

	svc := NewService(&Config{Enabled: true, Addr: freeAddr(t)}, modelsService, adminService, handlers.IntervalTypesConfig{}, nil, mgmt, log)
	require.NoError(t, svc.Start(t.Context()))
	t.Cleanup(func() { require.NoError(t, svc.Stop()) })

	sessionID := v.createSession(t, client)
	if v.redisDown {
		mr.SetError("down")
	}

	s, ok := svc.(*service)
	require.True(t, ok)

	return s.app, func(r *http.Request) {
		if v.header != "" {
			r.Header.Set("Authorization", v.header)
		}

		if sessionID != "" {
			r.AddCookie(&http.Cookie{Name: "cbt_session", Value: sessionID})
		}
	}
}

func (v *viewer) createSession(t *testing.T, client *redis.Client) string {
	t.Helper()

	if v.session == "" {
		return ""
	}

	id, err := management.NewSessionStore(client, map[string]time.Duration{v.session: time.Hour}).
		Create(t.Context(), &management.SessionData{Username: "ada", AuthMode: v.session})
	require.NoError(t, err)

	return id
}

// Every route the server registers is tried, so this covers one added later too.
func TestPrivateModelsAreHidden(t *testing.T) {
	github := &management.GitHubConfig{ClientID: "id", ClientSecret: "s", CallbackURL: "http://cbt.example/cb", Org: "org"}
	oidc := &management.OIDCConfig{IssuerURL: "http://127.0.0.1:1", ClientID: "id", CallbackURL: "http://cbt.example/api/v1/auth/oidc/callback", AllowedGroups: []string{"core"}}
	all := &management.AuthConfig{Password: "pw", GitHub: github, OIDC: oidc}

	viewers := map[string]*viewer{
		"management off":              {},
		"management off with cookie":  {session: "oidc"},
		"management without auth":     {auth: &management.AuthConfig{}},
		"signed out":                  {auth: all},
		"password":                    {auth: all, header: "Bearer pw"},
		"github":                      {auth: all, session: "github"},
		"unknown sign-in method":      {auth: all, session: "other"},
		"oidc turned off":             {auth: &management.AuthConfig{Password: "pw"}, header: "Bearer pw", session: "oidc"},
		"oidc with redis down":        {auth: all, header: "Bearer pw", session: "oidc", redisDown: true},
		"oidc":                        {auth: all, session: "oidc", seesSecret: true},
		"oidc and password":           {auth: all, session: "oidc", header: "Bearer pw", seesSecret: true},
		"oidc is the only one set up": {auth: &management.AuthConfig{OIDC: oidc}, session: "oidc", seesSecret: true},
	}

	for name, v := range viewers {
		t.Run(name, func(t *testing.T) {
			app, authorize := v.app(t)
			request := func(method, path string) (int, string) {
				req := httptest.NewRequest(method, path, strings.NewReader(`{"start_pos":1,"end_pos":2,"min":1,"max":2,"cascade":true}`))
				req.Header.Set("Content-Type", "application/json")
				authorize(req)

				resp, err := app.Test(req, fiber.TestConfig{Timeout: 10 * time.Second})
				require.NoError(t, err)

				defer func() { _ = resp.Body.Close() }()

				body, err := io.ReadAll(resp.Body)
				require.NoError(t, err)
				assert.Equal(t, "no-store", resp.Header.Get("Cache-Control"), path)

				return resp.StatusCode, string(body)
			}

			sawSecret := false

			for _, route := range app.GetRoutes(true) {
				path := strings.ReplaceAll(route.Path, ":position", "5")
				if route.Method == http.MethodHead || !strings.HasPrefix(path, "/api/") || strings.HasSuffix(path, "/logout") {
					continue
				}

				_, body := request(route.Method, strings.ReplaceAll(path, ":id", "db.blocks"))
				_, readerBody := request(route.Method, strings.ReplaceAll(path, ":id", "db.reader"))
				sawSecret = sawSecret || strings.Contains(body+readerBody, "secret")

				if v.seesSecret {
					continue
				}

				assert.NotContains(t, body+readerBody, "secret", "%s %s", route.Method, path)

				if !strings.Contains(path, ":id") {
					continue
				}

				missingStatus, missing := request(route.Method, strings.ReplaceAll(path, ":id", "db.missing"))

				for _, id := range []string{"db.secret_blocks", "db.secret_reader", "db.secret_report", "db.secret_disabled"} {
					status, got := request(route.Method, strings.ReplaceAll(path, ":id", id))
					assert.Equal(t, missingStatus, status, "%s %s %s", route.Method, path, id)
					assert.Equal(t, missing, got, "%s %s %s", route.Method, path, id)
				}
			}

			assert.Equal(t, v.seesSecret, sawSecret)

			if !v.seesSecret && !v.redisDown {
				_, reader := request(http.MethodGet, "/api/v1/models/transformations/db.reader")
				assert.Contains(t, reader, `"depends_on":["db.blocks",["db.blocks"]]`)

				_, unread := request(http.MethodPost, "/api/v1/admin/models/db.reader/delete-period")
				_, watched := request(http.MethodPost, "/api/v1/admin/models/db.watched/delete-period")
				assert.Equal(t, strings.ReplaceAll(unread, "db.reader", "db.watched"), watched)
			}

			status, _ := request(http.MethodGet, "/api/v1/models/transformations/db.secret_reader")
			assert.Equal(t, v.seesSecret, status == http.StatusOK)
			status, _ = request(http.MethodGet, "/api/v1/models/external/db.secret_blocks/bounds")
			assert.Equal(t, v.seesSecret, status == http.StatusOK)
		})
	}
}
