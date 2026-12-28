package emails

import (
	"errors"
	"fmt"
	"math/rand"
	"time"

	"github.com/streamingNotifyHub/internal/infrastructure/config"
	"github.com/streamingNotifyHub/internal/infrastructure/constants"
	"github.com/streamingNotifyHub/internal/modules/core/templates"
	"github.com/streamingNotifyHub/internal/modules/domains/entities/command"
	"github.com/streamingNotifyHub/internal/modules/domains/entities/email"
	"github.com/streamingNotifyHub/internal/modules/domains/ports"
)

// La vigencia del codigo la decide el servidor: es la misma con la que se
// guarda en Redis. El `time_code_verification` del cliente se ignora.
const registerOtpTTL = 5 * time.Minute

type SendClientOtpEmaisUseCase struct {
	RepositoryEmails ports.EmailsRepositoryInterface
}

func NewSendClientOtpEmaisUseCase(repo ports.EmailsRepositoryInterface) *SendClientOtpEmaisUseCase {
	return &SendClientOtpEmaisUseCase{
		RepositoryEmails: repo,
	}
}

func (uc *SendClientOtpEmaisUseCase) ExecuteSendClientEmailsUseCase(data command.SendOtpCommandRequest) (email.EntityEmailOtpResponse, error) {
	_, errValid := email.NewEntityOtp(data)

	if errValid != nil {
		return email.EntityEmailOtpResponse{}, config.NewErrCodeEntitiesDataInvalid(errors.New(errValid.Error()))
	}
	// Un reenvio por correo y minuto, aunque cambie la IP.
	allowed, err := config.AllowRate("notify:otp_register:email:"+data.Email, 1, time.Minute)
	if err != nil {
		return email.EntityEmailOtpResponse{}, config.NewInternalServerError(err)
	}
	if !allowed {
		return email.EntityEmailOtpResponse{}, config.NewTooManyRequests()
	}
	code := fmt.Sprintf("%06d", rand.Intn(1000000))

	data.Subject = fmt.Sprintf("Tu código de Nexus es %s", code)

	html, err := templates.OtpEmail{
		Title:    "Confirma tu correo",
		Intro:    "Escribe este código en Nexus para terminar de crear tu cuenta.",
		Email:    data.Email,
		Code:     code,
		TimeCode: fmt.Sprintf("%d minutos", int(registerOtpTTL.Minutes())),
	}.Render()
	if err != nil {
		return email.EntityEmailOtpResponse{}, config.NewInternalServerError(err)
	}

	// 5. Enviar al repositorio
	response, errRepository := uc.RepositoryEmails.SendOtpsEmails(data, html)
	if errRepository != nil {
		return email.EntityEmailOtpResponse{}, config.NewErrCodeBadRequestDataSystem(errRepository)
	}

	config.SetCache(fmt.Sprintf("%s:%s", constants.REDIS_KEYS[0], data.Email), map[string]string{"code": code}, registerOtpTTL)

	return response, nil
}
