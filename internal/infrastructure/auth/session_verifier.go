// Package auth verifica la sesion firmada que emite el backend de usuarios (Rust).
//
// Replica `verify_session_authorized` de app-ms-streaming-users-multimedia-rust:
// la cabecera `x-account-id` solo sirve para encontrar la sesion en Redis; la
// identidad que vale es el `user_id` guardado en esa sesion.
package auth

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/go-redis/redis/v8"
	"github.com/gofiber/fiber/v2"
	"github.com/google/uuid"
	"github.com/streamingNotifyHub/internal/infrastructure/config"
)

const (
	systemParametersRedisDB = 1
	sessionsRedisDB         = 3
	sessionPrefixParameter  = "system_parameters:key:KEY_SAVE_SESSIONS_USER"
	defaultSessionPrefix    = "auth:session:"
	maxSignatureAgeSeconds  = 60
	userIDLocal             = "auth_user_id"
)

// ErrUnauthorized agrupa todos los rechazos de sesion. Cualquier otro error es
// un fallo de infraestructura (Redis caido, JSON corrupto) y no culpa del cliente.
var ErrUnauthorized = errors.New("sesion no autorizada")

// Credentials son las cuatro cabeceras firmadas que manda el cliente.
type Credentials struct {
	AccountID   string
	Fingerprint string
	Timestamp   string
	Signature   string
}

// CredentialsFrom lee las cabeceras con cualquier fuente (HTTP o payload del WebSocket).
func CredentialsFrom(header func(string) string) Credentials {
	return Credentials{
		AccountID:   header("x-account-id"),
		Fingerprint: header("x-fingerprint"),
		Timestamp:   header("x-timestamp"),
		Signature:   header("x-signature"),
	}
}

// Session es el valor que el backend Rust guarda por dispositivo.
type Session struct {
	SessionToken string `json:"session_token"`
	SessionID    string `json:"session_id"`
	UserID       string `json:"user_id"`
	XFingerprint string `json:"xfingerprint"`
}

type systemParameterValue struct {
	Value    json.RawMessage `json:"value"`
	DataType string          `json:"dataType"`
}

type SessionVerifier struct {
	parameters *redis.Client
	sessions   *redis.Client
}

func NewSessionVerifier() *SessionVerifier {
	addr := os.Getenv("URL_REDIS_SYSTEM")
	return &SessionVerifier{
		parameters: config.GetRedisClient(addr, systemParametersRedisDB),
		sessions:   config.GetRedisClient(addr, sessionsRedisDB),
	}
}

// Verify devuelve el user_id de la sesion si las credenciales son validas.
func (v *SessionVerifier) Verify(ctx context.Context, credentials Credentials) (string, error) {
	accountID, err := uuid.Parse(credentials.AccountID)
	if err != nil {
		return "", ErrUnauthorized
	}
	prefix, err := v.sessionPrefix(ctx)
	if err != nil {
		return "", err
	}
	raw, err := v.sessions.Get(ctx, prefix+accountID.String()+":"+credentials.Fingerprint).Result()
	if err == redis.Nil {
		return "", ErrUnauthorized
	}
	if err != nil {
		return "", fmt.Errorf("leer sesion de redis: %w", err)
	}
	var session Session
	if err := json.Unmarshal([]byte(raw), &session); err != nil {
		return "", fmt.Errorf("decodificar sesion: %w", err)
	}
	if err := ValidateSession(session, credentials, time.Now()); err != nil {
		return "", err
	}
	return session.UserID, nil
}

// ValidateSession es la parte pura de la verificacion: huella, ventana de
// tiempo y firma HMAC-SHA256(clave=session_token, mensaje=timestamp).
func ValidateSession(session Session, credentials Credentials, now time.Time) error {
	if credentials.Fingerprint != session.XFingerprint {
		return ErrUnauthorized
	}
	if !isFreshTimestamp(credentials.Timestamp, now) {
		return ErrUnauthorized
	}
	if !isValidSignature(session.SessionToken, credentials.Timestamp, credentials.Signature) {
		return ErrUnauthorized
	}
	return nil
}

func isFreshTimestamp(timestamp string, now time.Time) bool {
	seconds, err := strconv.ParseInt(timestamp, 10, 64)
	if err != nil {
		return false
	}
	age := now.Unix() - seconds
	return age <= maxSignatureAgeSeconds && age >= -maxSignatureAgeSeconds
}

func isValidSignature(secret, message, signature string) bool {
	provided, err := hex.DecodeString(signature)
	if err != nil {
		return false
	}
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(message))
	return hmac.Equal(mac.Sum(nil), provided)
}

func (v *SessionVerifier) sessionPrefix(ctx context.Context) (string, error) {
	raw, err := v.parameters.Get(ctx, sessionPrefixParameter).Result()
	if err == redis.Nil {
		return defaultSessionPrefix, nil
	}
	if err != nil {
		return "", fmt.Errorf("leer prefijo de sesion: %w", err)
	}
	return ParseSessionPrefix(raw)
}

// ParseSessionPrefix interpreta el parametro igual que `read_cache_key_parameter`
// en Rust: `value` puede ser un objeto JSON o un string con JSON que trae `key`;
// si no, un TEXT plano es el prefijo y cualquier otra cosa usa el valor por defecto.
func ParseSessionPrefix(raw string) (string, error) {
	var parameter systemParameterValue
	if err := json.Unmarshal([]byte(raw), &parameter); err != nil {
		return "", fmt.Errorf("decodificar parametro de sesion: %w", err)
	}
	if key, ok := keyFromJSON(parameter.Value); ok {
		return normalizePrefix(key), nil
	}
	if strings.EqualFold(strings.TrimSpace(parameter.DataType), "TEXT") {
		var text string
		if json.Unmarshal(parameter.Value, &text) != nil {
			text = defaultSessionPrefix
		}
		return normalizePrefix(text), nil
	}
	return defaultSessionPrefix, nil
}

func keyFromJSON(value json.RawMessage) (string, bool) {
	var text string
	if json.Unmarshal(value, &text) == nil {
		value = json.RawMessage(text)
	}
	var parsed struct {
		Key *string `json:"key"`
	}
	if json.Unmarshal(value, &parsed) != nil || parsed.Key == nil {
		return "", false
	}
	return *parsed.Key, true
}

func normalizePrefix(value string) string {
	value = strings.TrimSpace(value)
	if strings.HasSuffix(value, ":") {
		return value
	}
	return value + ":"
}

// Middleware rechaza con 401 la peticion sin sesion valida y deja el user_id
// verificado disponible con UserID(c).
func (v *SessionVerifier) Middleware() fiber.Handler {
	return func(c *fiber.Ctx) error {
		ctx, cancel := context.WithTimeout(c.Context(), 3*time.Second)
		defer cancel()
		userID, err := v.Verify(ctx, CredentialsFrom(func(name string) string { return c.Get(name) }))
		if errors.Is(err, ErrUnauthorized) {
			return c.Status(fiber.StatusUnauthorized).JSON(fiber.Map{"error": "no autorizado"})
		}
		if err != nil {
			return err // el ErrorHandler lo registra y responde un 500 generico
		}
		c.Locals(userIDLocal, userID)
		return c.Next()
	}
}

// UserID devuelve el user_id que dejo el Middleware.
func UserID(c *fiber.Ctx) string {
	userID, _ := c.Locals(userIDLocal).(string)
	return userID
}
