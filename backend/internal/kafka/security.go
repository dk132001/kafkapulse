package kafka

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials/stscreds"
	"github.com/aws/aws-sdk-go-v2/service/sts"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sasl/aws"
	"github.com/twmb/franz-go/pkg/sasl/oauth"
	"github.com/twmb/franz-go/pkg/sasl/plain"
	"github.com/twmb/franz-go/pkg/sasl/scram"
)

type SecurityConfig struct {
	Protocol          string `json:"protocol,omitempty"`      // PLAINTEXT, SSL, SASL_PLAINTEXT, SASL_SSL
	SASLMechanism     string `json:"saslMechanism,omitempty"` // PLAIN, SCRAM-SHA-256, SCRAM-SHA-512, AWS_MSK_IAM, OAUTHBEARER
	Username          string `json:"username,omitempty"`
	Password          string `json:"password,omitempty"`
	TLSSkipVerify     bool   `json:"tlsSkipVerify,omitempty"`
	AWSRegion         string `json:"awsRegion,omitempty"`
	AWSProfile        string `json:"awsProfile,omitempty"`
	AWSRoleARN        string `json:"awsRoleArn,omitempty"`
	OAuthTokenURL     string `json:"oauthTokenUrl,omitempty"`
	OAuthClientID     string `json:"oauthClientId,omitempty"`
	OAuthClientSecret string `json:"oauthClientSecret,omitempty"`
	OAuthScope        string `json:"oauthScope,omitempty"`
	OAuthStaticToken  string `json:"oauthStaticToken,omitempty"`
	HasCredentials    bool   `json:"hasCredentials,omitempty"`
}

func (s SecurityConfig) Redacted() SecurityConfig {
	out := s
	out.HasCredentials = s.Password != "" || s.OAuthClientSecret != "" || s.OAuthStaticToken != ""
	out.Password = ""
	out.OAuthClientSecret = ""
	out.OAuthStaticToken = ""
	return out
}

func mergeSecrets(incoming, existing SecurityConfig) SecurityConfig {
	if incoming.Password == "" {
		incoming.Password = existing.Password
	}
	if incoming.OAuthClientSecret == "" {
		incoming.OAuthClientSecret = existing.OAuthClientSecret
	}
	if incoming.OAuthStaticToken == "" {
		incoming.OAuthStaticToken = existing.OAuthStaticToken
	}
	incoming.HasCredentials = false
	return incoming
}

func buildKgoOpts(brokers []string, sec SecurityConfig) ([]kgo.Opt, error) {
	opts := []kgo.Opt{
		kgo.SeedBrokers(brokers...),
		kgo.RequestTimeoutOverhead(5 * time.Second),
	}

	proto := strings.ToUpper(strings.TrimSpace(sec.Protocol))
	if proto == "SSL" || proto == "SASL_SSL" {
		opts = append(opts, kgo.DialTLSConfig(&tls.Config{
			InsecureSkipVerify: sec.TLSSkipVerify,
		}))
	}

	if proto == "SASL_PLAINTEXT" || proto == "SASL_SSL" {
		mech := strings.ToUpper(strings.TrimSpace(sec.SASLMechanism))
		switch mech {
		case "", "PLAIN":
			opts = append(opts, kgo.SASL(plain.Auth{
				User: sec.Username,
				Pass: sec.Password,
			}.AsMechanism()))
		case "SCRAM-SHA-256":
			opts = append(opts, kgo.SASL(scram.Auth{
				User: sec.Username,
				Pass: sec.Password,
			}.AsSha256Mechanism()))
		case "SCRAM-SHA-512":
			opts = append(opts, kgo.SASL(scram.Auth{
				User: sec.Username,
				Pass: sec.Password,
			}.AsSha512Mechanism()))
		case "AWS_MSK_IAM":
			opts = append(opts, kgo.SASL(aws.ManagedStreamingIAM(newMSKIAMAuthFn(sec))))
		case "OAUTHBEARER":
			if strings.TrimSpace(sec.OAuthStaticToken) == "" && strings.TrimSpace(sec.OAuthTokenURL) == "" {
				return nil, fmt.Errorf("OAUTHBEARER requires oauthTokenUrl or oauthStaticToken")
			}
			provider := newOAuthTokenProvider(sec)
			opts = append(opts, kgo.SASL(oauth.Oauth(provider.Auth)))
		default:
			return nil, fmt.Errorf("unsupported SASL mechanism: %s", mech)
		}
	}

	return opts, nil
}

func newMSKIAMAuthFn(sec SecurityConfig) func(context.Context) (aws.Auth, error) {
	return func(ctx context.Context) (aws.Auth, error) {
		var loadOpts []func(*awsconfig.LoadOptions) error
		if sec.AWSRegion != "" {
			loadOpts = append(loadOpts, awsconfig.WithRegion(sec.AWSRegion))
		}
		if sec.AWSProfile != "" {
			loadOpts = append(loadOpts, awsconfig.WithSharedConfigProfile(sec.AWSProfile))
		}

		cfg, err := awsconfig.LoadDefaultConfig(ctx, loadOpts...)
		if err != nil {
			return aws.Auth{}, fmt.Errorf("load AWS config for MSK IAM: %w", err)
		}

		credsProvider := cfg.Credentials
		if sec.AWSRoleARN != "" {
			stsClient := sts.NewFromConfig(cfg)
			credsProvider = stscreds.NewAssumeRoleProvider(stsClient, sec.AWSRoleARN)
		}

		creds, err := credsProvider.Retrieve(ctx)
		if err != nil {
			return aws.Auth{}, fmt.Errorf("retrieve AWS credentials for MSK IAM: %w", err)
		}

		return aws.Auth{
			AccessKey:    creds.AccessKeyID,
			SecretKey:    creds.SecretAccessKey,
			SessionToken: creds.SessionToken,
			UserAgent:    "kafkapulse",
		}, nil
	}
}

type oauthTokenProvider struct {
	sec        SecurityConfig
	httpClient *http.Client
	mu         sync.Mutex
	cachedTok  string
	expiresAt  time.Time
}

func newOAuthTokenProvider(sec SecurityConfig) *oauthTokenProvider {
	client := &http.Client{Timeout: 8 * time.Second}
	if sec.TLSSkipVerify {
		client.Transport = &http.Transport{
			TLSClientConfig: &tls.Config{InsecureSkipVerify: true},
		}
	}
	return &oauthTokenProvider{
		sec:        sec,
		httpClient: client,
	}
}

func (p *oauthTokenProvider) Auth(ctx context.Context) (oauth.Auth, error) {
	if p.sec.OAuthStaticToken != "" {
		return oauth.Auth{Token: p.sec.OAuthStaticToken}, nil
	}

	p.mu.Lock()
	defer p.mu.Unlock()

	if p.cachedTok != "" && time.Now().Before(p.expiresAt) {
		return oauth.Auth{Token: p.cachedTok}, nil
	}

	form := url.Values{}
	form.Set("grant_type", "client_credentials")
	if p.sec.OAuthClientID != "" {
		form.Set("client_id", p.sec.OAuthClientID)
	}
	if p.sec.OAuthClientSecret != "" {
		form.Set("client_secret", p.sec.OAuthClientSecret)
	}
	if p.sec.OAuthScope != "" {
		form.Set("scope", p.sec.OAuthScope)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, p.sec.OAuthTokenURL, strings.NewReader(form.Encode()))
	if err != nil {
		return oauth.Auth{}, fmt.Errorf("build OAuth token request: %w", err)
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")

	resp, err := p.httpClient.Do(req)
	if err != nil {
		return oauth.Auth{}, fmt.Errorf("fetch OAuth token: %w", err)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return oauth.Auth{}, err
	}
	if resp.StatusCode >= 300 {
		return oauth.Auth{}, fmt.Errorf("OAuth token endpoint HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}

	var tokResp struct {
		AccessToken string `json:"access_token"`
		ExpiresIn   int64  `json:"expires_in"`
	}
	if err := json.Unmarshal(body, &tokResp); err != nil {
		return oauth.Auth{}, fmt.Errorf("decode OAuth token response: %w", err)
	}
	if tokResp.AccessToken == "" {
		return oauth.Auth{}, fmt.Errorf("OAuth token response missing access_token")
	}

	ttl := time.Duration(tokResp.ExpiresIn) * time.Second
	if ttl <= 30*time.Second {
		ttl = 60 * time.Second
	} else {
		ttl -= 30 * time.Second
	}
	p.cachedTok = tokResp.AccessToken
	p.expiresAt = time.Now().Add(ttl)

	return oauth.Auth{Token: p.cachedTok}, nil
}
