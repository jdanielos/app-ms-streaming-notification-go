package notifications

import "testing"

func TestOtpEmailTextsDependOnPurpose(t *testing.T) {
	if title, _ := otpEmailTexts("login_verification"); title != "Confirma que eres tú" {
		t.Fatalf("inicio de sesion: %q", title)
	}
	if title, _ := otpEmailTexts("default"); title != "Recupera tu contraseña" {
		t.Fatalf("recuperacion: %q", title)
	}
}
