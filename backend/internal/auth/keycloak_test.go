package auth

import (
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"path/filepath"
	"testing"
	"time"
)

func signTestJWT(t *testing.T, priv *rsa.PrivateKey, kid string, claims map[string]any) string {
	t.Helper()
	hdrJSON, _ := json.Marshal(map[string]string{
		"alg": "RS256",
		"typ": "JWT",
		"kid": kid,
	})
	claimsJSON, _ := json.Marshal(claims)
	signingInput := base64.RawURLEncoding.EncodeToString(hdrJSON) + "." + base64.RawURLEncoding.EncodeToString(claimsJSON)
	sum := sha256.Sum256([]byte(signingInput))
	sig, err := rsa.SignPKCS1v15(rand.Reader, priv, crypto.SHA256, sum[:])
	if err != nil {
		t.Fatalf("sign jwt: %v", err)
	}
	return signingInput + "." + base64.RawURLEncoding.EncodeToString(sig)
}

func TestVerifyTokenAndRoleExtraction(t *testing.T) {
	priv, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("generate rsa key: %v", err)
	}

	v := NewVerifierWithKeys(
		"https://sso.example.com/realms/kafkapulse",
		"kafkapulse-ui",
		"kafkapulse-ui",
		map[string]crypto.PublicKey{"kid-1": &priv.PublicKey},
	)

	tok := signTestJWT(t, priv, "kid-1", map[string]any{
		"sub":                "user-123",
		"iss":                "https://sso.example.com/realms/kafkapulse",
		"azp":                "kafkapulse-ui",
		"exp":                time.Now().Add(5 * time.Minute).Unix(),
		"preferred_username": "alice",
		"realm_access": map[string]any{
			"roles": []string{"viewer"},
		},
		"resource_access": map[string]any{
			"kafkapulse-ui": map[string]any{
				"roles": []string{"operator"},
			},
		},
	})

	p, err := v.VerifyToken(t.Context(), tok)
	if err != nil {
		t.Fatalf("VerifyToken failed: %v", err)
	}
	if p.Username != "alice" {
		t.Fatalf("expected username alice, got %q", p.Username)
	}
	if p.EffectiveRole != RoleOperator {
		t.Fatalf("expected effectiveRole operator, got %q", p.EffectiveRole)
	}
	if !HasRole(p.EffectiveRole, RoleViewer) || !HasRole(p.EffectiveRole, RoleOperator) || HasRole(p.EffectiveRole, RoleAdmin) {
		t.Fatalf("unexpected role hierarchy check for %q", p.EffectiveRole)
	}

	expiredTok := signTestJWT(t, priv, "kid-1", map[string]any{
		"sub": "user-123",
		"iss": "https://sso.example.com/realms/kafkapulse",
		"azp": "kafkapulse-ui",
		"exp": time.Now().Add(-5 * time.Minute).Unix(),
	})
	if _, err := v.VerifyToken(t.Context(), expiredTok); err == nil {
		t.Fatalf("expected expired token to fail verification")
	}
}

func TestAuditLoggerPersistence(t *testing.T) {
	path := filepath.Join(t.TempDir(), "audit.jsonl")
	al := NewAuditLogger(path)
	al.Record(AuditEntry{
		Actor:  "alice",
		Role:   RoleOperator,
		Method: "POST",
		Path:   "/api/topics/orders/produce",
		Action: "produce_message",
		Status: 201,
		Source: "rest",
	})
	al.Record(AuditEntry{
		Actor:  "bob",
		Role:   RoleAdmin,
		Method: "DELETE",
		Path:   "/api/topics/old-topic",
		Action: "delete_topic",
		Status: 200,
		Source: "rest",
	})

	al2 := NewAuditLogger(path)
	recent := al2.Recent(10)
	if len(recent) != 2 {
		t.Fatalf("expected 2 entries, got %d", len(recent))
	}
	if recent[0].Actor != "bob" || recent[1].Actor != "alice" {
		t.Fatalf("unexpected order of recent audit entries: %+v", recent)
	}
}
