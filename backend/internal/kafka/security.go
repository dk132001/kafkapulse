package kafka

import (
	"crypto/tls"
	"fmt"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sasl/plain"
	"github.com/twmb/franz-go/pkg/sasl/scram"
)

type SecurityConfig struct {
	Protocol      string `json:"protocol,omitempty"`      // PLAINTEXT, SSL, SASL_PLAINTEXT, SASL_SSL
	SASLMechanism string `json:"saslMechanism,omitempty"` // PLAIN, SCRAM-SHA-256, SCRAM-SHA-512
	Username      string `json:"username,omitempty"`
	Password      string `json:"password,omitempty"`
	TLSSkipVerify bool   `json:"tlsSkipVerify,omitempty"`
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
		default:
			return nil, fmt.Errorf("unsupported SASL mechanism: %s", mech)
		}
	}

	return opts, nil
}
