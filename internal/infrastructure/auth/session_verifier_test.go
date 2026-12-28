package auth

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"strconv"
	"testing"
	"time"
)

func sign(secret, message string) string {
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(message))
	return hex.EncodeToString(mac.Sum(nil))
}

func TestValidateSession(t *testing.T) {
	now := time.Unix(1_800_000_000, 0)
	session := Session{SessionToken: "token-secreto", UserID: "u-1", XFingerprint: "huella"}
	fresh := strconv.FormatInt(now.Unix(), 10)
	stale := strconv.FormatInt(now.Unix()-61, 10)

	cases := []struct {
		name        string
		credentials Credentials
		wantErr     bool
	}{
		{"firma valida", Credentials{Fingerprint: "huella", Timestamp: fresh, Signature: sign("token-secreto", fresh)}, false},
		{"firma invalida", Credentials{Fingerprint: "huella", Timestamp: fresh, Signature: sign("otro-token", fresh)}, true},
		{"timestamp viejo", Credentials{Fingerprint: "huella", Timestamp: stale, Signature: sign("token-secreto", stale)}, true},
		{"huella distinta", Credentials{Fingerprint: "otra", Timestamp: fresh, Signature: sign("token-secreto", fresh)}, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := ValidateSession(session, tc.credentials, now)
			if tc.wantErr != (err != nil) {
				t.Fatalf("error = %v, se esperaba error: %v", err, tc.wantErr)
			}
			if err != nil && !errors.Is(err, ErrUnauthorized) {
				t.Fatalf("error = %v, se esperaba ErrUnauthorized", err)
			}
		})
	}
}

func TestParseSessionPrefix(t *testing.T) {
	cases := map[string]string{
		`{"value":{"key":"auth:session"},"dataType":"JSON"}`:  "auth:session:",
		`{"value":"{\"key\":\" sess: \"}","dataType":"json"}`: "sess:",
		`{"value":"texto","dataType":"TEXT"}`:                 "texto:",
		`{"value":5,"dataType":"NUMBER"}`:                     defaultSessionPrefix,
	}
	for raw, want := range cases {
		got, err := ParseSessionPrefix(raw)
		if err != nil || got != want {
			t.Errorf("ParseSessionPrefix(%s) = %q, %v; se esperaba %q", raw, got, err, want)
		}
	}
}
