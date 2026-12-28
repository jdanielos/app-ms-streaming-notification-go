// Package templates arma el HTML de los correos.
package templates

import (
	"bytes"
	"html/template"
	"os"
	"strings"
	"time"
)

const otpEmailPath = "internal/modules/core/templates/SendOtpsEmail.html"

// OtpEmail es lo que cambia de un correo de codigo a otro.
type OtpEmail struct {
	Title    string
	Intro    string
	Email    string
	Code     string
	TimeCode string
}

// Render arma el correo. La plantilla se lee en cada envio, asi que un cambio de
// diseño se ve sin reiniciar el servicio.
func (e OtpEmail) Render() (string, error) {
	return e.renderFrom(otpEmailPath, time.Now())
}

func (e OtpEmail) renderFrom(path string, now time.Time) (string, error) {
	tmpl, err := template.ParseFiles(path)
	if err != nil {
		return "", err
	}
	var html bytes.Buffer
	err = tmpl.Execute(&html, map[string]any{
		"title":       e.Title,
		"intro":       e.Intro,
		"email":       e.Email,
		"codeOtp":     e.Code,
		"digits":      strings.Split(e.Code, ""),
		"timeCode":    e.TimeCode,
		"requestedAt": now.Format("02/01/2006, 15:04 UTC-07"),
		"siteUrl":     os.Getenv("APP_PUBLIC_URL"),
		"year":        now.Year(),
	})
	return html.String(), err
}
