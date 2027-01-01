package management

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/gofiber/fiber/v3"
	"github.com/redis/go-redis/v9"
	"github.com/sirupsen/logrus"
)

const (
	sessionKeyPrefix  = "cbt:session:"
	sessionCookieName = "cbt_session"
)

// ErrAuthModeDisabled is returned when creating a session for a sign-in method that is not enabled.
var ErrAuthModeDisabled = errors.New("sign-in method is not enabled")

// SessionData holds the data associated with an authenticated session.
type SessionData struct {
	Username  string `json:"username"`
	AuthMode  string `json:"auth_mode"`
	CreatedAt int64  `json:"created_at"`
}

// SessionStore manages sessions backed by Redis.
type SessionStore struct {
	client *redis.Client
	ttls   map[string]time.Duration
}

// NewSessionStore creates a new Redis-backed session store. ttls holds the session lifetime of each
// enabled sign-in method. Sessions from any other method are not valid.
func NewSessionStore(client *redis.Client, ttls map[string]time.Duration) *SessionStore {
	return &SessionStore{
		client: client,
		ttls:   ttls,
	}
}

// Create generates a new session ID, stores the data in Redis, and returns
// the session ID.
func (s *SessionStore) Create(
	ctx context.Context,
	data *SessionData,
) (string, error) {
	ttl, ok := s.ttls[data.AuthMode]
	if !ok {
		return "", fmt.Errorf("%w: %q", ErrAuthModeDisabled, data.AuthMode)
	}

	id, err := generateSessionID()
	if err != nil {
		return "", fmt.Errorf("generate session id: %w", err)
	}

	data.CreatedAt = time.Now().Unix()

	raw, err := jsonMarshal(data)
	if err != nil {
		return "", fmt.Errorf("marshal session data: %w", err)
	}

	key := sessionKeyPrefix + id
	if err := s.client.Set(ctx, key, raw, ttl).Err(); err != nil {
		return "", fmt.Errorf("store session: %w", err)
	}

	return id, nil
}

// Get retrieves session data for the given session ID. Returns nil if the
// session does not exist, has expired, or is from a sign-in method that is no
// longer enabled.
func (s *SessionStore) Get(
	ctx context.Context,
	id string,
) (*SessionData, error) {
	key := sessionKeyPrefix + id

	raw, err := s.client.Get(ctx, key).Bytes()
	if err != nil {
		if errors.Is(err, redis.Nil) {
			return nil, nil
		}

		return nil, fmt.Errorf("get session: %w", err)
	}

	var data SessionData
	if err := json.Unmarshal(raw, &data); err != nil {
		return nil, fmt.Errorf("unmarshal session data: %w", err)
	}

	if _, ok := s.ttls[data.AuthMode]; !ok {
		return nil, nil
	}

	return &data, nil
}

// Delete removes a session from Redis.
func (s *SessionStore) Delete(ctx context.Context, id string) error {
	key := sessionKeyPrefix + id

	if err := s.client.Del(ctx, key).Err(); err != nil {
		return fmt.Errorf("delete session: %w", err)
	}

	return nil
}

// setSessionCookie stores a new session in the browser.
func setSessionCookie(c fiber.Ctx, sessionID, callbackURL string, ttl time.Duration) {
	c.Cookie(&fiber.Cookie{
		Name:     sessionCookieName,
		Value:    sessionID,
		Path:     "/",
		HTTPOnly: true,
		Secure:   strings.HasPrefix(callbackURL, "https://"),
		SameSite: fiber.CookieSameSiteLaxMode,
		MaxAge:   int(ttl.Seconds()),
	})
}

// LogoutHandler returns a handler that deletes the session and clears the cookie.
func LogoutHandler(store *SessionStore, log logrus.FieldLogger) fiber.Handler {
	return func(c fiber.Ctx) error {
		if sessionID := c.Cookies(sessionCookieName); sessionID != "" {
			if err := store.Delete(c.Context(), sessionID); err != nil {
				log.WithError(err).Warn("Failed to delete session from Redis")
			}
		}

		c.Cookie(&fiber.Cookie{
			Name:     sessionCookieName,
			Value:    "",
			Path:     "/",
			HTTPOnly: true,
			MaxAge:   -1,
		})

		return c.JSON(fiber.Map{"ok": true})
	}
}

func generateSessionID() (string, error) {
	b := make([]byte, 32)
	if _, err := randRead(b); err != nil {
		return "", fmt.Errorf("read random bytes: %w", err)
	}

	return hex.EncodeToString(b), nil
}
