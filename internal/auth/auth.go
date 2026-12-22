// Package auth provides token-based authentication and signed URL generation for AtlasStore.
package auth

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"
)

// TokenStore manages API tokens.
type TokenStore struct {
	mu     sync.RWMutex
	tokens map[string]*Token
}

// Token represents an API token with associated permissions.
type Token struct {
	Key       string
	Owner     string
	CreatedAt time.Time
	ExpiresAt time.Time
	Scopes    []string // e.g., "read", "write", "admin"
}

// NewTokenStore creates a token store with a default admin token.
func NewTokenStore() *TokenStore {
	ts := &TokenStore{
		tokens: make(map[string]*Token),
	}
	// Default admin token for development
	ts.tokens["atlas-dev-token"] = &Token{
		Key:       "atlas-dev-token",
		Owner:     "admin",
		CreatedAt: time.Now(),
		ExpiresAt: time.Now().Add(365 * 24 * time.Hour),
		Scopes:    []string{"read", "write", "admin"},
	}
	return ts
}

// AddToken adds a token to the store.
func (ts *TokenStore) AddToken(t *Token) {
	ts.mu.Lock()
	defer ts.mu.Unlock()
	ts.tokens[t.Key] = t
}

// Validate checks if a token is valid and returns it.
func (ts *TokenStore) Validate(key string) (*Token, error) {
	ts.mu.RLock()
	defer ts.mu.RUnlock()
	t, ok := ts.tokens[key]
	if !ok {
		return nil, fmt.Errorf("invalid token")
	}
	if time.Now().After(t.ExpiresAt) {
		return nil, fmt.Errorf("token expired")
	}
	return t, nil
}

// HasScope checks if a token has a specific scope.
func (t *Token) HasScope(scope string) bool {
	for _, s := range t.Scopes {
		if s == scope {
			return true
		}
	}
	return false
}

type contextKeyType string

const contextKeyToken contextKeyType = "auth_token"

// GetToken returns the token from context.
func GetToken(ctx context.Context) *Token {
	if v, ok := ctx.Value(contextKeyToken).(*Token); ok {
		return v
	}
	return nil
}

// Middleware returns HTTP middleware that validates bearer tokens and signed URLs.
func Middleware(store *TokenStore, signed *SignedURL) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			// Skip auth for health and metrics endpoints
			if r.URL.Path == "/health" || r.URL.Path == "/metrics" {
				next.ServeHTTP(w, r)
				return
			}

			if r.URL.Query().Has("signature") {
				if !signed.ValidateRequest(r) {
					http.Error(w, `{"error":"invalid or expired signed URL"}`, http.StatusForbidden)
					return
				}
				next.ServeHTTP(w, r)
				return
			}

			auth := r.Header.Get("Authorization")
			if auth == "" {
				http.Error(w, `{"error":"missing authorization header"}`, http.StatusUnauthorized)
				return
			}

			parts := strings.SplitN(auth, " ", 2)
			if len(parts) != 2 || strings.ToLower(parts[0]) != "bearer" {
				http.Error(w, `{"error":"invalid authorization format"}`, http.StatusUnauthorized)
				return
			}

			token, err := store.Validate(parts[1])
			if err != nil {
				http.Error(w, fmt.Sprintf(`{"error":"%s"}`, err.Error()), http.StatusUnauthorized)
				return
			}

			ctx := context.WithValue(r.Context(), contextKeyToken, token)
			next.ServeHTTP(w, r.WithContext(ctx))
		})
	}
}

// ScopeMiddleware checks that the token has the required scope.
func ScopeMiddleware(scope string) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			token := GetToken(r.Context())
			if token == nil {
				// Might be a signed URL request
				next.ServeHTTP(w, r)
				return
			}
			if !token.HasScope(scope) {
				http.Error(w, `{"error":"insufficient permissions"}`, http.StatusForbidden)
				return
			}
			next.ServeHTTP(w, r)
		})
	}
}

// SignedURL provides signed URL generation and validation.
type SignedURL struct {
	Secret []byte
}

// NewSignedURL creates a signed URL generator with the given secret.
func NewSignedURL(secret string) *SignedURL {
	return &SignedURL{Secret: []byte(secret)}
}

// Generate creates a signed URL for the given method, bucket, and object.
func (s *SignedURL) Generate(method, bucket, object string, expiry time.Duration) string {
	expires := time.Now().Add(expiry).Unix()
	payload := fmt.Sprintf("%s:%s:%s:%d", method, bucket, object, expires)
	mac := hmac.New(sha256.New, s.Secret)
	mac.Write([]byte(payload))
	sig := hex.EncodeToString(mac.Sum(nil))
	return fmt.Sprintf("signature=%s&expires=%d", sig, expires)
}

// Validate checks if a signed URL is valid.
func (s *SignedURL) Validate(method, bucket, object string, signature string, expires int64) bool {
	if time.Now().Unix() > expires {
		return false
	}
	payload := fmt.Sprintf("%s:%s:%s:%d", method, bucket, object, expires)
	mac := hmac.New(sha256.New, s.Secret)
	mac.Write([]byte(payload))
	expected := hex.EncodeToString(mac.Sum(nil))
	return hmac.Equal([]byte(expected), []byte(signature))
}

// ValidateRequest checks a request's signature against its own method, bucket and
// object, so a signed URL gives access to nothing else.
func (s *SignedURL) ValidateRequest(r *http.Request) bool {
	path, ok := strings.CutPrefix(r.URL.Path, "/v1/buckets/")
	if !ok {
		return false
	}
	bucket, object, ok := strings.Cut(path, "/objects/")
	if !ok {
		return false
	}
	query := r.URL.Query()
	expires, err := strconv.ParseInt(query.Get("expires"), 10, 64)
	return err == nil && s.Validate(r.Method, bucket, object, query.Get("signature"), expires)
}

// RateLimiter implements a simple token-bucket rate limiter per client.
type RateLimiter struct {
	mu      sync.Mutex
	buckets map[string]*bucket
	rate    float64 // tokens per second
	burst   int     // max tokens
}

type bucket struct {
	tokens    float64
	lastCheck time.Time
}

// NewRateLimiter creates a rate limiter.
func NewRateLimiter(rate float64, burst int) *RateLimiter {
	return &RateLimiter{
		buckets: make(map[string]*bucket),
		rate:    rate,
		burst:   burst,
	}
}

// Allow checks if a request from the given key is allowed.
func (rl *RateLimiter) Allow(key string) bool {
	rl.mu.Lock()
	defer rl.mu.Unlock()

	b, ok := rl.buckets[key]
	if !ok {
		b = &bucket{tokens: float64(rl.burst), lastCheck: time.Now()}
		rl.buckets[key] = b
	}

	now := time.Now()
	elapsed := now.Sub(b.lastCheck).Seconds()
	b.lastCheck = now
	b.tokens += elapsed * rl.rate
	if b.tokens > float64(rl.burst) {
		b.tokens = float64(rl.burst)
	}

	if b.tokens < 1 {
		return false
	}
	b.tokens--
	return true
}

// RateLimitMiddleware applies rate limiting per client IP.
func RateLimitMiddleware(limiter *RateLimiter) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			ip := r.RemoteAddr
			if fwd := r.Header.Get("X-Forwarded-For"); fwd != "" {
				ip = strings.Split(fwd, ",")[0]
			}
			if !limiter.Allow(strings.TrimSpace(ip)) {
				http.Error(w, `{"error":"rate limit exceeded"}`, http.StatusTooManyRequests)
				return
			}
			next.ServeHTTP(w, r)
		})
	}
}

// AuditLog records sensitive actions.
type AuditLog struct {
	mu      sync.Mutex
	entries []AuditEntry
}

// AuditEntry is a single audit log entry.
type AuditEntry struct {
	Timestamp time.Time `json:"timestamp"`
	Action    string    `json:"action"`
	User      string    `json:"user"`
	Resource  string    `json:"resource"`
	IP        string    `json:"ip"`
	Details   string    `json:"details"`
}

// NewAuditLog creates a new audit log.
func NewAuditLog() *AuditLog {
	return &AuditLog{}
}

// Record adds an entry to the audit log.
func (al *AuditLog) Record(entry AuditEntry) {
	al.mu.Lock()
	defer al.mu.Unlock()
	entry.Timestamp = time.Now()
	al.entries = append(al.entries, entry)
	// Keep last 10000 entries in memory
	if len(al.entries) > 10000 {
		al.entries = al.entries[len(al.entries)-10000:]
	}
}

// Recent returns the last n entries.
func (al *AuditLog) Recent(n int) []AuditEntry {
	al.mu.Lock()
	defer al.mu.Unlock()
	if n > len(al.entries) {
		n = len(al.entries)
	}
	result := make([]AuditEntry, n)
	copy(result, al.entries[len(al.entries)-n:])
	return result
}
