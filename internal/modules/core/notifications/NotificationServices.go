package notifications

import (
	"fmt"
	"time"

	"github.com/streamingNotifyHub/internal/infrastructure/config"
	"github.com/streamingNotifyHub/internal/infrastructure/constants"
	"github.com/streamingNotifyHub/internal/modules/core/templates"
	"github.com/streamingNotifyHub/internal/modules/domains/entities/command"
	"github.com/streamingNotifyHub/internal/modules/domains/entities/email"
	"github.com/streamingNotifyHub/internal/modules/domains/ports"
)

type NotificationServices struct {
	ports ports.EventEmailsInterface
}

func NewSendClientOtpEmaisUseCase(ports ports.EventEmailsInterface) *NotificationServices {
	return &NotificationServices{
		ports: ports,
	}
}

// otpEmailTexts dice para que es el codigo. El tipo lo pone el servicio de usuarios:
// "login_verification" al iniciar sesion y "default" al recuperar la contraseña.
func otpEmailTexts(typeTemplated string) (title, intro string) {
	if typeTemplated == "login_verification" {
		return "Confirma que eres tú", "Escribe este código en Nexus para terminar de iniciar sesión."
	}
	return "Recupera tu contraseña", "Escribe este código en Nexus para crear una contraseña nueva."
}

func (uc *NotificationServices) SendOtpService(data *command.AuthenticatedUserCommand) (email.EntityEmailOtpResponse, error) {
	code := data.Code
	if code == "" {
		return email.EntityEmailOtpResponse{}, config.NewErrCodeEntitiesDataInvalid(fmt.Errorf("código OTP no configurado"))
	}

	title, intro := otpEmailTexts(data.TypeTemplated)
	html, err := templates.OtpEmail{
		Title: title, Intro: intro, Email: data.Email, Code: code, TimeCode: "5 minutos",
	}.Render()
	if err != nil {
		return email.EntityEmailOtpResponse{}, config.NewInternalServerError(err)
	}

	// 5. Enviar al repositorio
	response, errRepository := uc.ports.SendOtpsEmail(data, html)
	if errRepository != nil {
		return email.EntityEmailOtpResponse{}, config.NewErrCodeBadRequestDataSystem(errRepository)
	}

	cacheKey := fmt.Sprintf("%s:%s", constants.REDIS_KEYS[0], data.Email)
	cacheValue := map[string]string{"code": code}
	if data.TypeTemplated == "login_verification" && data.ChallengeID != "" {
		cacheKey = fmt.Sprintf("auth:login_email_otp:%s", data.ChallengeID)
		// Rust deserializa este valor como LoginEmailOtp. No se puede guardar
		// solamente el codigo porque se perderia el identificador del desafio.
		cacheValue["challenge_id"] = data.ChallengeID
	}
	config.SetCache(cacheKey, cacheValue, 5*time.Minute)

	return response, nil
}
