package auth

import (
	"context"
	"crypto"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/sha512"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/kafkapulse/backend/internal/config"
)

const (
	RoleViewer   = "viewer"
	RoleOperator = "operator"
	RoleAdmin    = "admin"
)

type Principal struct {
	Subject       string   `json:"sub"`
	Username      string   `json:"username"`
	Email         string   `json:"email,omitempty"`
	Roles         []string `json:"roles"`
	EffectiveRole string   `json:"effectiveRole"`
	Authenticated bool     `json:"authenticated"`
	AuthEnabled   bool     `json:"authEnabled"`
}

type contextKey string

const principalContextKey contextKey = "kafkapulse_principal"

func WithPrincipal(ctx context.Context, p Principal) context.Context {
	return context.WithValue(ctx, principalContextKey, p)
}

func PrincipalFromContext(ctx context.Context) (Principal, bool) {
	p, ok := ctx.Value(principalContextKey).(Principal)
	return p, ok
}

func RoleLevel(role string) int {
	switch strings.ToLower(strings.TrimSpace(role)) {
	case RoleAdmin:
		return 3
	case RoleOperator:
		return 2
	case RoleViewer:
		return 1
	default:
		return 0
	}
}

func HasRole(effectiveRole, requiredRole string) bool {
	return RoleLevel(effectiveRole) >= RoleLevel(requiredRole)
}

type Verifier struct {
	enabled    bool
	issuerURL  string
	clientID   string
	jwksURL    string
	audience   string
	httpClient *http.Client

	mu          sync.RWMutex
	keys        map[string]crypto.PublicKey
	lastFetch   time.Time
	lastRefresh time.Time
}

func NewVerifier(cfg config.Config) *Verifier {
	jwksURL := cfg.KeycloakJWKSURL
	if jwksURL == "" && cfg.KeycloakIssuerURL != "" {
		jwksURL = strings.TrimRight(cfg.KeycloakIssuerURL, "/") + "/protocol/openid-connect/certs"
	}
	return &Verifier{
		enabled:    cfg.AuthEnabled,
		issuerURL:  strings.TrimRight(cfg.KeycloakIssuerURL, "/"),
		clientID:   cfg.KeycloakClientID,
		jwksURL:    jwksURL,
		audience:   cfg.KeycloakAudience,
		httpClient: &http.Client{Timeout: 8 * time.Second},
		keys:       make(map[string]crypto.PublicKey),
	}
}

// NewVerifierWithKeys creates a verifier with preloaded public keys (useful for unit tests).
func NewVerifierWithKeys(issuerURL, clientID, audience string, keys map[string]crypto.PublicKey) *Verifier {
	copied := make(map[string]crypto.PublicKey, len(keys))
	for k, v := range keys {
		copied[k] = v
	}
	return &Verifier{
		enabled:   true,
		issuerURL: strings.TrimRight(issuerURL, "/"),
		clientID:  clientID,
		audience:  audience,
		keys:      copied,
		lastFetch: time.Now(),
	}
}

func (v *Verifier) Enabled() bool {
	return v != nil && v.enabled
}

func (v *Verifier) AuthenticateRequest(r *http.Request) (Principal, error) {
	if !v.Enabled() {
		return Principal{
			Subject:       "local-dev",
			Username:      "local-operator",
			Roles:         []string{RoleAdmin},
			EffectiveRole: RoleAdmin,
			Authenticated: false,
			AuthEnabled:   false,
		}, nil
	}

	token := extractToken(r)
	if token == "" {
		return Principal{}, errors.New("missing bearer token")
	}
	return v.VerifyToken(r.Context(), token)
}

func extractToken(r *http.Request) string {
	authHeader := strings.TrimSpace(r.Header.Get("Authorization"))
	if len(authHeader) > 7 && strings.EqualFold(authHeader[:7], "Bearer ") {
		return strings.TrimSpace(authHeader[7:])
	}
	// EventSource in browsers cannot set custom Authorization headers.
	if q := strings.TrimSpace(r.URL.Query().Get("access_token")); q != "" {
		return q
	}
	return ""
}

type jwtHeader struct {
	Alg string `json:"alg"`
	Kid string `json:"kid"`
	Typ string `json:"typ"`
}

type jwtClaims struct {
	Sub               string   `json:"sub"`
	Iss               string   `json:"iss"`
	Azp               string   `json:"azp"`
	Aud               any      `json:"aud"`
	Exp               int64    `json:"exp"`
	Nbf               int64    `json:"nbf"`
	PreferredUsername string   `json:"preferred_username"`
	Name              string   `json:"name"`
	Email             string   `json:"email"`
	Roles             []string `json:"roles"`
	RealmAccess       struct {
		Roles []string `json:"roles"`
	} `json:"realm_access"`
	ResourceAccess map[string]struct {
		Roles []string `json:"roles"`
	} `json:"resource_access"`
}

func (v *Verifier) VerifyToken(ctx context.Context, rawToken string) (Principal, error) {
	parts := strings.Split(rawToken, ".")
	if len(parts) != 3 {
		return Principal{}, errors.New("malformed JWT")
	}

	headerBytes, err := base64.RawURLEncoding.DecodeString(parts[0])
	if err != nil {
		return Principal{}, fmt.Errorf("decode JWT header: %w", err)
	}
	var hdr jwtHeader
	if err := json.Unmarshal(headerBytes, &hdr); err != nil {
		return Principal{}, fmt.Errorf("parse JWT header: %w", err)
	}

	payloadBytes, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return Principal{}, fmt.Errorf("decode JWT payload: %w", err)
	}
	var claims jwtClaims
	if err := json.Unmarshal(payloadBytes, &claims); err != nil {
		return Principal{}, fmt.Errorf("parse JWT claims: %w", err)
	}

	sigBytes, err := base64.RawURLEncoding.DecodeString(parts[2])
	if err != nil {
		return Principal{}, fmt.Errorf("decode JWT signature: %w", err)
	}

	key, err := v.resolveKey(ctx, hdr.Kid)
	if err != nil {
		return Principal{}, err
	}

	signingInput := []byte(parts[0] + "." + parts[1])
	if err := verifySignature(hdr.Alg, key, signingInput, sigBytes); err != nil {
		return Principal{}, err
	}

	now := time.Now().Unix()
	const leeway = int64(30)
	if claims.Exp == 0 || now > claims.Exp+leeway {
		return Principal{}, errors.New("token expired")
	}
	if claims.Nbf != 0 && now+leeway < claims.Nbf {
		return Principal{}, errors.New("token not yet valid")
	}
	if v.issuerURL != "" && strings.TrimRight(claims.Iss, "/") != v.issuerURL {
		return Principal{}, fmt.Errorf("unexpected token issuer %q", claims.Iss)
	}
	if v.audience != "" && !matchesAudience(claims.Aud, claims.Azp, v.audience) {
		return Principal{}, errors.New("token audience mismatch")
	}

	roles := v.extractRoles(claims)
	effective := pickHighestRole(roles)
	username := claims.PreferredUsername
	if username == "" {
		username = claims.Name
	}
	if username == "" {
		username = claims.Sub
	}

	return Principal{
		Subject:       claims.Sub,
		Username:      username,
		Email:         claims.Email,
		Roles:         roles,
		EffectiveRole: effective,
		Authenticated: true,
		AuthEnabled:   true,
	}, nil
}

func (v *Verifier) extractRoles(claims jwtClaims) []string {
	seen := make(map[string]struct{})
	var out []string
	add := func(list []string) {
		for _, r := range list {
			r = strings.TrimSpace(r)
			if r == "" {
				continue
			}
			if _, ok := seen[r]; !ok {
				seen[r] = struct{}{}
				out = append(out, r)
			}
		}
	}
	add(claims.RealmAccess.Roles)
	if v.clientID != "" {
		if rc, ok := claims.ResourceAccess[v.clientID]; ok {
			add(rc.Roles)
		}
	}
	add(claims.Roles)
	return out
}

func pickHighestRole(roles []string) string {
	best := ""
	bestLevel := 0
	for _, r := range roles {
		lvl := RoleLevel(r)
		if lvl > bestLevel {
			bestLevel = lvl
			best = strings.ToLower(strings.TrimSpace(r))
		}
	}
	return best
}

func matchesAudience(aud any, azp, expected string) bool {
	if azp == expected {
		return true
	}
	switch a := aud.(type) {
	case string:
		return a == expected
	case []any:
		for _, item := range a {
			if s, ok := item.(string); ok && s == expected {
				return true
			}
		}
	}
	return false
}

func (v *Verifier) resolveKey(ctx context.Context, kid string) (crypto.PublicKey, error) {
	v.mu.RLock()
	key, ok := v.keys[kid]
	fresh := time.Since(v.lastFetch) < 5*time.Minute
	canRefresh := time.Since(v.lastRefresh) > 30*time.Second
	v.mu.RUnlock()

	if ok && fresh {
		return key, nil
	}
	if v.jwksURL == "" {
		if ok {
			return key, nil
		}
		return nil, errors.New("no JWKS URL configured")
	}
	if !ok && !canRefresh && fresh {
		return nil, fmt.Errorf("signing key %q not found in JWKS", kid)
	}

	if err := v.refreshJWKS(ctx); err != nil {
		if ok {
			return key, nil
		}
		return nil, err
	}

	v.mu.RLock()
	defer v.mu.RUnlock()
	if kid == "" && len(v.keys) == 1 {
		for _, only := range v.keys {
			return only, nil
		}
	}
	key, ok = v.keys[kid]
	if !ok {
		return nil, fmt.Errorf("signing key %q not found in JWKS", kid)
	}
	return key, nil
}

type jwksResponse struct {
	Keys []jwkEntry `json:"keys"`
}

type jwkEntry struct {
	Kty string `json:"kty"`
	Kid string `json:"kid"`
	Use string `json:"use"`
	N   string `json:"n"`
	E   string `json:"e"`
	Crv string `json:"crv"`
	X   string `json:"x"`
	Y   string `json:"y"`
}

func (v *Verifier) refreshJWKS(ctx context.Context) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, v.jwksURL, nil)
	if err != nil {
		return err
	}
	resp, err := v.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("fetch JWKS: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("JWKS endpoint returned HTTP %d", resp.StatusCode)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return err
	}

	var parsed jwksResponse
	if err := json.Unmarshal(body, &parsed); err != nil {
		return fmt.Errorf("parse JWKS: %w", err)
	}

	next := make(map[string]crypto.PublicKey, len(parsed.Keys))
	for _, entry := range parsed.Keys {
		if entry.Use != "" && entry.Use != "sig" {
			continue
		}
		if pub, err := parseJWK(entry); err == nil {
			next[entry.Kid] = pub
		}
	}

	v.mu.Lock()
	v.keys = next
	v.lastFetch = time.Now()
	v.lastRefresh = time.Now()
	v.mu.Unlock()
	return nil
}

func parseJWK(entry jwkEntry) (crypto.PublicKey, error) {
	switch entry.Kty {
	case "RSA":
		nb, err := base64.RawURLEncoding.DecodeString(entry.N)
		if err != nil {
			return nil, err
		}
		eb, err := base64.RawURLEncoding.DecodeString(entry.E)
		if err != nil {
			return nil, err
		}
		eVal := 0
		for _, b := range eb {
			eVal = (eVal << 8) | int(b)
		}
		if eVal <= 0 {
			return nil, errors.New("invalid RSA exponent")
		}
		return &rsa.PublicKey{
			N: new(big.Int).SetBytes(nb),
			E: eVal,
		}, nil
	case "EC":
		var curve elliptic.Curve
		switch entry.Crv {
		case "P-256":
			curve = elliptic.P256()
		case "P-384":
			curve = elliptic.P384()
		default:
			return nil, fmt.Errorf("unsupported EC curve %q", entry.Crv)
		}
		xb, err := base64.RawURLEncoding.DecodeString(entry.X)
		if err != nil {
			return nil, err
		}
		yb, err := base64.RawURLEncoding.DecodeString(entry.Y)
		if err != nil {
			return nil, err
		}
		return &ecdsa.PublicKey{
			Curve: curve,
			X:     new(big.Int).SetBytes(xb),
			Y:     new(big.Int).SetBytes(yb),
		}, nil
	default:
		return nil, fmt.Errorf("unsupported JWK kty %q", entry.Kty)
	}
}

func verifySignature(alg string, key crypto.PublicKey, signingInput, sig []byte) error {
	switch alg {
	case "RS256", "RS384", "RS512":
		pub, ok := key.(*rsa.PublicKey)
		if !ok {
			return errors.New("signing key is not RSA")
		}
		hashAlgo, digest := hashForAlg(alg, signingInput)
		if err := rsa.VerifyPKCS1v15(pub, hashAlgo, digest, sig); err != nil {
			return errors.New("invalid JWT signature")
		}
		return nil
	case "ES256", "ES384":
		pub, ok := key.(*ecdsa.PublicKey)
		if !ok {
			return errors.New("signing key is not ECDSA")
		}
		_, digest := hashForAlg(alg, signingInput)
		coordLen := len(sig) / 2
		if len(sig) == 0 || len(sig)%2 != 0 {
			return errors.New("invalid ECDSA signature length")
		}
		r := new(big.Int).SetBytes(sig[:coordLen])
		s := new(big.Int).SetBytes(sig[coordLen:])
		if !ecdsa.Verify(pub, digest, r, s) {
			return errors.New("invalid JWT signature")
		}
		return nil
	default:
		return fmt.Errorf("unsupported JWT algorithm %q", alg)
	}
}

func hashForAlg(alg string, data []byte) (crypto.Hash, []byte) {
	switch alg {
	case "RS384", "ES384":
		sum := sha512.Sum384(data)
		return crypto.SHA384, sum[:]
	case "RS512":
		sum := sha512.Sum512(data)
		return crypto.SHA512, sum[:]
	default:
		sum := sha256.Sum256(data)
		return crypto.SHA256, sum[:]
	}
}
