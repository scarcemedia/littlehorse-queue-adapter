package main

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"math"
	"net"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/littlehorse-enterprises/littlehorse/sdk-go/lhproto"
	"github.com/littlehorse-enterprises/littlehorse/sdk-go/littlehorse"
	"google.golang.org/grpc"
)

func validateLHEnv() error {
	host, port, tenant := os.Getenv("LHC_API_HOST"), os.Getenv("LHC_API_PORT"), os.Getenv("LHC_TENANT_ID")
	if host == "" || port == "" || tenant == "" {
		return errors.New("LHC_API_HOST, LHC_API_PORT and LHC_TENANT_ID are required")
	}
	if strings.ContainsAny(host, "/@?# \t\r\n") {
		return errors.New("LHC_API_HOST must be a hostname or IP, without a scheme, port or credentials")
	}
	if _, _, err := net.SplitHostPort(host + ":" + port); err != nil {
		return errors.New("invalid LHC_API_HOST/LHC_API_PORT (IPv6 addresses must be bracketed)")
	}
	portNum, err := strconv.Atoi(port)
	if err != nil || portNum < 1 || portNum > 65535 {
		return errors.New("LHC_API_PORT must be an integer between 1 and 65535")
	}
	if !namePattern.MatchString(tenant) {
		return errors.New("LHC_TENANT_ID must be an alphanumeric/hyphen name with alphanumeric ends")
	}
	protocol := os.Getenv("LHC_API_PROTOCOL")
	if protocol != "" && protocol != "PLAINTEXT" && protocol != "TLS" {
		return errors.New("LHC_API_PROTOCOL must be PLAINTEXT or TLS")
	}
	cert, key, ca := os.Getenv("LHC_CLIENT_CERT"), os.Getenv("LHC_CLIENT_KEY"), os.Getenv("LHC_CA_CERT")
	id, secret, tokenURL := os.Getenv("LHC_OAUTH_CLIENT_ID"), os.Getenv("LHC_OAUTH_CLIENT_SECRET"), os.Getenv("LHC_OAUTH_ACCESS_TOKEN_URL")
	if os.Getenv("LHC_OAUTH_SERVER_URL") != "" || os.Getenv("LHC_OAUTH_CREDENTIALS_LOCATION") != "" {
		return errors.New("interactive OAuth is unsupported; use LHC_OAUTH_CLIENT_ID, LHC_OAUTH_CLIENT_SECRET and LHC_OAUTH_ACCESS_TOKEN_URL")
	}
	if (id != "" || secret != "" || tokenURL != "") && (id == "" || secret == "" || tokenURL == "") {
		return errors.New("OAuth client credentials require LHC_OAUTH_CLIENT_ID, LHC_OAUTH_CLIENT_SECRET and LHC_OAUTH_ACCESS_TOKEN_URL together")
	}
	if protocol != "TLS" && (cert != "" || key != "" || ca != "" || id != "") {
		return errors.New("TLS and OAuth settings require LHC_API_PROTOCOL=TLS")
	}
	if tokenURL != "" {
		u, err := url.Parse(tokenURL)
		if err != nil || u.Scheme != "https" || u.Host == "" || u.User != nil || u.Fragment != "" {
			return errors.New("LHC_OAUTH_ACCESS_TOKEN_URL must be an absolute HTTPS URL without userinfo or fragment")
		}
	}
	if (cert == "") != (key == "") {
		return errors.New("LHC_CLIENT_CERT and LHC_CLIENT_KEY must be set together")
	}
	if cert != "" {
		if _, err := tls.LoadX509KeyPair(cert, key); err != nil {
			return errors.New("LHC_CLIENT_CERT/LHC_CLIENT_KEY must contain a readable valid certificate/key pair")
		}
	}
	if ca != "" {
		pem, err := os.ReadFile(ca)
		if err != nil || !x509.NewCertPool().AppendCertsFromPEM(pem) {
			return errors.New("LHC_CA_CERT must contain readable PEM CA certificates")
		}
	}
	for _, name := range []string{"LHC_GRPC_KEEPALIVE_TIME_MS", "LHC_GRPC_KEEPALIVE_TIMEOUT_MS"} {
		if value := os.Getenv(name); value != "" {
			n, err := strconv.ParseInt(value, 10, 64)
			if err != nil || n <= 0 || n > math.MaxInt64/int64(time.Millisecond) {
				return fmt.Errorf("%s must be a positive, representable millisecond duration", name)
			}
		}
	}
	if value := os.Getenv("LHC_GRPC_RESOURCE_EXHAUSTED_RETRY"); value != "" {
		enabled, err := strconv.ParseBool(value)
		if err != nil || enabled {
			return errors.New("LHC_GRPC_RESOURCE_EXHAUSTED_RETRY must be false; this adapter does not retry quota failures")
		}
	}
	return nil
}

func connect(cfg config) (lhproto.LittleHorseClient, *grpc.ClientConn, error) {
	if err := validateLHEnv(); err != nil {
		return nil, nil, err
	}
	if _, err := os.UserHomeDir(); err != nil {
		return nil, nil, errors.New("HOME must be set for LittleHorse SDK initialization")
	}
	// The SDK's OAuth token source uses context.TODO and http.DefaultClient.
	// Bound token HTTP calls too; configure once, before any requests start.
	http.DefaultClient = &http.Client{Timeout: cfg.rpcTimeout}
	lhConfig := littlehorse.NewConfigFromEnv()
	lhConfig.GrpcResourceExhaustedRetry = false
	lhConfig.UnaryInterceptors = nil
	client, err := lhConfig.GetGrpcClient()
	if err != nil {
		return nil, nil, errors.New("LittleHorse SDK client initialization failed")
	}
	conn, err := lhConfig.GetGrpcConn(lhConfig.ApiHost + ":" + lhConfig.ApiPort)
	if err != nil {
		return nil, nil, errors.New("LittleHorse SDK connection initialization failed")
	}
	return *client, conn, nil
}
