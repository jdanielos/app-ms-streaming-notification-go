package templates

import (
	"os"
	"strings"
	"testing"
	"time"
)

func TestOtpEmailRender(t *testing.T) {
	t.Setenv("APP_PUBLIC_URL", "https://nexus.example")
	now := time.Date(2026, 12, 28, 10, 5, 0, 0, time.FixedZone("", -5*3600))
	html, err := OtpEmail{
		Title: "Recupera tu contraseña", Intro: "Escribe este código en Nexus para crear una contraseña nueva.",
		Email: "ana@example.com", Code: "482915", TimeCode: "5 minutos",
	}.renderFrom("SendOtpsEmail.html", now)
	if err != nil {
		t.Fatal(err)
	}
	if got := strings.Count(html, `<span class="digit"`); got != 6 {
		t.Fatalf("casillas = %d", got)
	}
	for _, want := range []string{
		"Recupera tu contraseña", "ana@example.com", "28/12/2026, 10:05 UTC-05",
		"https://nexus.example/legal/terms", "https://nexus.example/legal/privacy", "© 2026 Nexus",
	} {
		if !strings.Contains(strings.ReplaceAll(html, "&#43;", "+"), want) {
			t.Errorf("falta %q", want)
		}
	}
	// OTP_EMAIL_PREVIEW=ruta guarda el correo para verlo en el navegador.
	if path := os.Getenv("OTP_EMAIL_PREVIEW"); path != "" {
		if err := os.WriteFile(path, []byte(html), 0o600); err != nil {
			t.Fatal(err)
		}
	}
}
