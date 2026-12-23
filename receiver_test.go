package qstash

import (
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"github.com/golang-jwt/jwt/v5"
	"github.com/stretchr/testify/assert"
	"os"
	"strings"
	"testing"
	"time"
)

func sign(body string, key string) (string, error) {
	// Compute SHA-256 hash
	hash := sha256.New()
	hash.Write([]byte(body))
	bodyHash := hash.Sum(nil)

	bodyHashBase64 := base64.URLEncoding.EncodeToString(bodyHash)
	bodyHashBase64 = strings.Trim(bodyHashBase64, "=")

	// Create JWT payload
	now := time.Now().Unix()
	payload := jwt.MapClaims{
		"aud":  "",
		"body": bodyHashBase64,
		"exp":  now + 300,
		"iat":  now,
		"iss":  "Upstash",
		"jti":  fmt.Sprintf("%f", float64(now)), // Converting time to a string to mimic Python's time.time()
		"nbf":  now,
		"sub":  "https://example.com",
	}

	// Create JWT token
	token := jwt.NewWithClaims(jwt.SigningMethodHS256, payload)
	token.Header["alg"] = "HS256"
	token.Header["typ"] = "JWT"

	// Sign the token
	signature, err := token.SignedString([]byte(key))
	if err != nil {
		return "", err
	}

	return signature, nil
}

func TestVerify(t *testing.T) {

	receiver := NewReceiverWithEnv()

	body, err := json.Marshal(map[string]string{"hello": "world"})
	assert.NoError(t, err)

	signature, err := sign(string(body), os.Getenv(currentSigningKeyEnvProperty))
	assert.NoError(t, err)

	err = receiver.Verify(VerifyOptions{
		Signature: signature,
		Url:       "https://example.com",
		Body:      string(body),
	})
	assert.NoError(t, err)
}

func TestFailedVerify(t *testing.T) {
	receiver := NewReceiverWithEnv()

	body, err := json.Marshal(map[string]string{"hello": "world"})
	assert.NoError(t, err)

	signature, err := sign(string(body), os.Getenv(currentSigningKeyEnvProperty))
	assert.NoError(t, err)

	err = receiver.Verify(VerifyOptions{
		Signature: signature,
		Url:       "https://example.com/fail",
		Body:      string(body),
	})
	assert.Error(t, err)
}

func TestVerifySigningKeys(t *testing.T) {
	const body = `{"hello":"world"}`

	tests := []struct {
		name          string
		current, next string
		signedWith    string
		want          error
	}{
		{"current key", "current", "next", "current", nil},
		{"next key", "current", "next", "next", nil},
		{"only current key", "current", "", "current", nil},
		{"only next key", "", "next", "next", nil},
		{"unknown key", "current", "next", "other", ErrInvalidSignature},
		{"empty key, both set", "current", "next", "", ErrInvalidSignature},
		{"empty key, no next key", "current", "", "", ErrInvalidSignature},
		{"empty key, no current key", "", "next", "", ErrInvalidSignature},
		{"blank key", "current", " ", " ", ErrInvalidSignature},
		{"no keys", "", "", "", ErrNoSigningKey},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			signature, err := sign(body, tt.signedWith)
			assert.NoError(t, err)

			err = NewReceiver(tt.current, tt.next).Verify(VerifyOptions{Signature: signature, Body: body})
			assert.ErrorIs(t, err, tt.want)
		})
	}
}

func TestVerifyTokenRequirements(t *testing.T) {
	const body = `{"hello":"world"}`
	hash := sha256.Sum256([]byte(body))
	expiry := time.Now().Add(time.Minute).Unix()

	tests := []struct {
		name   string
		method jwt.SigningMethod
		exp    any
		want   error
	}{
		{"valid", jwt.SigningMethodHS256, expiry, nil},
		{"no expiry", jwt.SigningMethodHS256, nil, ErrInvalidSignature},
		{"expired", jwt.SigningMethodHS256, time.Now().Add(-time.Minute).Unix(), ErrInvalidSignature},
		{"other algorithm", jwt.SigningMethodHS512, expiry, ErrInvalidSignature},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			payload := jwt.MapClaims{"iss": "Upstash", "body": base64.URLEncoding.EncodeToString(hash[:])}
			if tt.exp != nil {
				payload["exp"] = tt.exp
			}
			signature, err := jwt.NewWithClaims(tt.method, payload).SignedString([]byte("current"))
			assert.NoError(t, err)

			err = NewReceiver("current", "next").Verify(VerifyOptions{Signature: signature, Body: body})
			assert.ErrorIs(t, err, tt.want)
		})
	}
}
