package kafka

import (
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
)

func TestOAuthBearerTokenFetchAndCache(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if err := r.ParseForm(); err != nil {
			t.Fatalf("parse form: %v", err)
		}
		if r.FormValue("grant_type") != "client_credentials" {
			t.Fatalf("unexpected grant_type: %s", r.FormValue("grant_type"))
		}
		if r.FormValue("client_id") != "kafka-client" || r.FormValue("client_secret") != "secret-123" {
			t.Fatalf("unexpected client credentials")
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"access_token":"tok-abc-123","expires_in":300}`))
	}))
	defer srv.Close()

	sec := SecurityConfig{
		Protocol:          "SASL_SSL",
		SASLMechanism:     "OAUTHBEARER",
		OAuthTokenURL:     srv.URL,
		OAuthClientID:     "kafka-client",
		OAuthClientSecret: "secret-123",
		OAuthScope:        "kafka.read",
	}

	if _, err := buildKgoOpts([]string{"localhost:9093"}, sec); err != nil {
		t.Fatalf("buildKgoOpts OAUTHBEARER: %v", err)
	}

	provider := newOAuthTokenProvider(sec)
	a1, err := provider.Auth(t.Context())
	if err != nil {
		t.Fatalf("first Auth call: %v", err)
	}
	a2, err := provider.Auth(t.Context())
	if err != nil {
		t.Fatalf("second Auth call: %v", err)
	}
	if a1.Token != "tok-abc-123" || a2.Token != "tok-abc-123" {
		t.Fatalf("unexpected token: %q / %q", a1.Token, a2.Token)
	}
	if calls.Load() != 1 {
		t.Fatalf("expected cached token (1 HTTP call), got %d", calls.Load())
	}
}

func TestOAuthBearerRequiresTokenOrURL(t *testing.T) {
	_, err := buildKgoOpts([]string{"localhost:9093"}, SecurityConfig{
		Protocol:      "SASL_SSL",
		SASLMechanism: "OAUTHBEARER",
	})
	if err == nil {
		t.Fatalf("expected error when neither oauthTokenUrl nor oauthStaticToken is provided")
	}
}

func TestAWSMSKIAMCredentialsFromEnv(t *testing.T) {
	t.Setenv("AWS_ACCESS_KEY_ID", "AKIAIOSFODNN7EXAMPLE")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY")
	t.Setenv("AWS_SESSION_TOKEN", "sess-tok")

	sec := SecurityConfig{
		Protocol:      "SASL_SSL",
		SASLMechanism: "AWS_MSK_IAM",
		AWSRegion:     "us-east-1",
	}
	if _, err := buildKgoOpts([]string{"b-1.msk.us-east-1.amazonaws.com:9098"}, sec); err != nil {
		t.Fatalf("buildKgoOpts AWS_MSK_IAM: %v", err)
	}

	authFn := newMSKIAMAuthFn(sec)
	creds, err := authFn(t.Context())
	if err != nil {
		t.Fatalf("MSK IAM authFn: %v", err)
	}
	if creds.AccessKey != "AKIAIOSFODNN7EXAMPLE" || creds.SessionToken != "sess-tok" {
		t.Fatalf("unexpected AWS credentials: %+v", creds)
	}
}
