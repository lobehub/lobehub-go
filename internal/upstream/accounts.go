package upstream

import (
	"context"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/golang-jwt/jwt/v5"

	"github.com/lobehub/lobehub-go/internal/js"
	"github.com/lobehub/lobehub-go/internal/provider"
)

// digest names a secret in memory without keeping it as a key.
func digest(secret string) string {
	sum := sha256.Sum256([]byte(secret))
	return hex.EncodeToString(sum[:])
}

type counter struct{ n atomic.Uint32 }

func (c *counter) next() int { return int(c.n.Add(1) - 1) }

func (u *Upstream) authorizeCopilot(ch *channel, fields *js.Object) error {
	github, kept := js.AsString(fields.Get("githubToken")), js.AsString(fields.Get("copilotToken"))
	expires := millis(fields.Get("copilotTokenExpiresAt"))
	if kept == "" || expires.IsZero() || !u.Now().Before(expires.Add(-5*time.Minute)) {
		kept = ""
	}
	if github == "" && kept == "" {
		return &provider.RefusedError{Type: "InvalidGithubCopilotToken", Message: "GitHub Personal Access Token or OAuth token is required"}
	}
	account := github
	if account == "" {
		account = kept
	}
	ch.call.Route.AccountToken = account
	ch.copilot = u.copilots.getOr(digest(account), func() *provider.CopilotTokens {
		return &provider.CopilotTokens{
			GitHubToken: github, Kept: kept, KeptExpires: expires, Now: u.Now, Client: u.web.client(provider.PlainClient, ""),
		}
	})
	return nil
}

func millis(value any) time.Time {
	n := js.ToNumber(value)
	if !(n > 0) {
		return time.Time{}
	}
	return time.UnixMilli(int64(n))
}

const (
	googleTokenURL   = "https://oauth2.googleapis.com/token"
	googleCloudScope = "https://www.googleapis.com/auth/cloud-platform"
)

// vertexToken is the access token of one service account.
type vertexToken struct {
	mu      sync.Mutex
	token   string
	expires time.Time
}

func (u *Upstream) authorizeVertex(ctx context.Context, ch *channel, key string) error {
	refuse := func(message string) error {
		return &provider.RefusedError{Type: "InvalidVertexCredentials", Message: message}
	}
	route := &ch.call.Route
	if key == "" {
		return &provider.RefusedError{Type: "InvalidProviderAPIKey", Message: "InvalidProviderAPIKey"}
	}
	value, _ := js.Parse(key)
	account := js.AsObject(value)
	field := func(name string) string { return js.AsString(account.Get(name)) }
	email, private, project := field("client_email"), field("private_key"), field("project_id")
	if field("type") != "service_account" || email == "" || private == "" || project == "" {
		return refuse("Expected VertexAI service account credentials")
	}
	// The region becomes part of the host name.
	if region := js.AsString(route.Options.Get("location")); region != "" && !vertexRegion.MatchString(region) {
		return refuse("Invalid VertexAI region")
	}
	if js.AsString(route.Options.Get("project")) == "" {
		route.Options = route.Options.With("project", project)
	}
	signer, err := jwt.ParseRSAPrivateKeyFromPEM([]byte(private))
	if err != nil {
		return refuse("the private key of the VertexAI service account cannot be read")
	}
	kept := u.vertex.getOr(digest(email+"\x00"+private), func() *vertexToken { return &vertexToken{} })
	kept.mu.Lock()
	defer kept.mu.Unlock()
	if kept.token == "" || !u.Now().Before(kept.expires.Add(-5*time.Minute)) {
		token, life, err := u.exchangeVertex(ctx, email, signer)
		if err != nil {
			return err
		}
		kept.token, kept.expires = token, u.Now().Add(life)
	}
	route.APIKey = kept.token
	return nil
}

func (u *Upstream) exchangeVertex(ctx context.Context, email string, signer *rsa.PrivateKey) (string, time.Duration, error) {
	now := u.Now()
	assertion, err := jwt.NewWithClaims(jwt.SigningMethodRS256, jwt.MapClaims{
		"iss": email, "scope": googleCloudScope, "aud": googleTokenURL, "iat": now.Unix(), "exp": now.Add(time.Hour).Unix(),
	}).SignedString(signer)
	if err != nil {
		return "", 0, err
	}
	status, answer, err := u.postForm(ctx, googleTokenURL, url.Values{
		"grant_type": {"urn:ietf:params:oauth:grant-type:jwt-bearer"}, "assertion": {assertion},
	})
	if err != nil {
		if ctx.Err() != nil {
			return "", 0, ctx.Err()
		}
		return "", 0, vertexRefused("the Google token endpoint cannot be reached")
	}
	token := js.AsString(answer.Get("access_token"))
	if status != http.StatusOK || token == "" {
		message := js.AsString(answer.Get("error"))
		if more := js.AsString(answer.Get("error_description")); more != "" {
			message += ": " + more
		}
		return "", 0, vertexRefused(message)
	}
	seconds, _ := answer.Get("expires_in").(float64)
	return token, time.Duration(seconds) * time.Second, nil
}

func vertexRefused(message string) error {
	return &provider.Failure{Type: "ProviderBizError", Name: "Error", Message: message, Detail: js.Obj(
		"error", js.Obj("message", message), "errorType", "ProviderBizError", "provider", "vertexai",
	)}
}

// postForm sends a form to a token endpoint and reads the JSON answer, an
// empty object when it is something else.
func (u *Upstream) postForm(ctx context.Context, address string, form url.Values) (int, *js.Object, error) {
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, address, strings.NewReader(form.Encode()))
	if err != nil {
		return 0, nil, err
	}
	request.Header.Set("Accept", "application/json")
	request.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	answer, err := u.web.client(provider.PlainClient, "").Do(request)
	if err != nil {
		return 0, nil, err
	}
	defer func() { _ = answer.Body.Close() }()
	text, err := io.ReadAll(io.LimitReader(answer.Body, 1<<20))
	if err != nil {
		return 0, nil, err
	}
	value, _ := js.Parse(string(text))
	document := js.AsObject(value)
	if document == nil {
		document = js.Obj()
	}
	return answer.StatusCode, document, nil
}
