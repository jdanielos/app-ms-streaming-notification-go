package emails

import (
	"encoding/json"
	"log/slog"
	"time"

	"github.com/gofiber/fiber/v2"
	"github.com/streamingNotifyHub/internal/infrastructure/config"

	"github.com/streamingNotifyHub/internal/modules/core/emails"
	"github.com/streamingNotifyHub/internal/modules/domains/entities/command"
)

type SendClientOtpEmaisHandler struct {
	Usecase *emails.SendClientOtpEmaisUseCase
}

func NewSendClientOtpEmaisHandler(usc *emails.SendClientOtpEmaisUseCase) *SendClientOtpEmaisHandler {
	return &SendClientOtpEmaisHandler{
		Usecase: usc,
	}
}

// Tope por IP de la ruta publica de registro: sin el, cualquiera la usa para
// bombardear buzones desde el remitente oficial.
const maxOtpRequestsPerIPPerMinute = 5

func (uc *SendClientOtpEmaisHandler) ExecuteSendClientEmailsHandlers(c *fiber.Ctx) error {
	allowed, err := config.AllowRate("notify:otp_register:ip:"+c.IP(), maxOtpRequestsPerIPPerMinute, time.Minute)
	if err != nil {
		return err
	}
	if !allowed {
		return config.NewTooManyRequests()
	}

	var data command.SendOtpCommandRequest

	// Parseamos el JSON directamente para no depender del Content-Type enviado
	// por el cliente y conservar un mensaje claro cuando el body sea inválido.
	if err := json.Unmarshal(c.Body(), &data); err != nil {
		slog.Warn("error: " + err.Error())
		return config.NewUnprStatusUnprocessableEntity(err)
	}
	response, errRepository := uc.Usecase.ExecuteSendClientEmailsUseCase(data)

	if errRepository != nil {
		slog.Error("error: " + errRepository.Error())
		return errRepository
	}

	return config.SendOk(c, response, "Opt sucessfull")
}
