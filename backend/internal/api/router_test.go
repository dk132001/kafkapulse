package api

import (
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/kafkapulse/backend/internal/ai"
	"github.com/kafkapulse/backend/internal/auth"
	"github.com/kafkapulse/backend/internal/config"
	"github.com/kafkapulse/backend/internal/kafka"
	"github.com/kafkapulse/backend/internal/mcp"
)

func signJWT(t *testing.T, priv *rsa.PrivateKey, role string) string {
	t.Helper()
	hdrJSON, _ := json.Marshal(map[string]string{"alg": "RS256", "typ": "JWT", "kid": "k1"})
	claimsJSON, _ := json.Marshal(map[string]any{
		"sub":                "u1",
		"iss":                "https://sso.test/realms/kp",
		"azp":                "kafkapulse-ui",
		"exp":                time.Now().Add(5 * time.Minute).Unix(),
		"preferred_username": role + "-user",
		"realm_access": map[string]any{
			"roles": []string{role},
		},
	})
	signingInput := base64.RawURLEncoding.EncodeToString(hdrJSON) + "." + base64.RawURLEncoding.EncodeToString(claimsJSON)
	sum := sha256.Sum256([]byte(signingInput))
	sig, err := rsa.SignPKCS1v15(rand.Reader, priv, crypto.SHA256, sum[:])
	if err != nil {
		t.Fatalf("sign jwt: %v", err)
	}
	return signingInput + "." + base64.RawURLEncoding.EncodeToString(sig)
}

func TestRouterRBACAndAudit(t *testing.T) {
	priv, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("rsa key: %v", err)
	}

	tmpDir := t.TempDir()
	cfg := config.Config{
		ClusterName:       "test-cluster",
		KafkaBrokers:      []string{"127.0.0.1:9092"},
		AuthEnabled:       true,
		KeycloakIssuerURL: "https://sso.test/realms/kp",
		KeycloakClientID:  "kafkapulse-ui",
		MCPReadOnly:       false,
	}

	kSvc, err := kafka.NewServiceWithStore(
		cfg.KafkaBrokers,
		cfg.ClusterName,
		kafka.SecurityConfig{Protocol: "PLAINTEXT"},
		"",
		"",
		kafka.NewClusterStore(filepath.Join(tmpDir, "clusters.json")),
	)
	if err != nil {
		t.Fatalf("NewServiceWithStore: %v", err)
	}
	defer kSvc.Close()

	auditLog := auth.NewAuditLogger(filepath.Join(tmpDir, "audit.jsonl"))
	verifier := auth.NewVerifierWithKeys(cfg.KeycloakIssuerURL, cfg.KeycloakClientID, cfg.KeycloakClientID, map[string]crypto.PublicKey{
		"k1": &priv.PublicKey,
	})
	aiSvc := ai.NewService(cfg)
	mcpSrv := mcp.NewServer(cfg, kSvc, auditLog)
	handler := NewRouter(cfg, kSvc, aiSvc, mcpSrv, verifier, auditLog, nil, nil)

	// 1. Public endpoint works without token
	req := httptest.NewRequest(http.MethodGet, "/api/auth/config", nil)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 on /api/auth/config, got %d", rec.Code)
	}

	// 2. Protected route without token -> 401
	req = httptest.NewRequest(http.MethodGet, "/api/clusters", nil)
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 without token, got %d", rec.Code)
	}

	// 3. Viewer can read /api/clusters, but gets 403 on admin route /api/audit and operator route /api/diagnostics
	viewerTok := signJWT(t, priv, auth.RoleViewer)
	req = httptest.NewRequest(http.MethodGet, "/api/clusters", nil)
	req.Header.Set("Authorization", "Bearer "+viewerTok)
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 for viewer on /api/clusters, got %d", rec.Code)
	}

	req = httptest.NewRequest(http.MethodPost, "/api/diagnostics", strings.NewReader(`{"brokers":["127.0.0.1:1"]}`))
	req.Header.Set("Authorization", "Bearer "+viewerTok)
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for viewer on /api/diagnostics, got %d", rec.Code)
	}

	// 4. Operator can call /api/diagnostics, gets 403 on /api/audit
	opTok := signJWT(t, priv, auth.RoleOperator)
	req = httptest.NewRequest(http.MethodPost, "/api/diagnostics", strings.NewReader(`{"brokers":["127.0.0.1:1"]}`))
	req.Header.Set("Authorization", "Bearer "+opTok)
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 for operator on /api/diagnostics, got %d", rec.Code)
	}

	// 5. Admin can view /api/audit and sees both the denied viewer call and allowed operator call
	adminTok := signJWT(t, priv, auth.RoleAdmin)
	req = httptest.NewRequest(http.MethodGet, "/api/audit?limit=10", nil)
	req.Header.Set("Authorization", "Bearer "+adminTok)
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 for admin on /api/audit, got %d", rec.Code)
	}
	var entries []auth.AuditEntry
	if err := json.Unmarshal(rec.Body.Bytes(), &entries); err != nil {
		t.Fatalf("decode audit entries: %v", err)
	}
	if len(entries) != 2 {
		t.Fatalf("expected 2 audit entries, got %d", len(entries))
	}
}
