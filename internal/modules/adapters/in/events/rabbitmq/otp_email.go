package events

import (
	"encoding/json"
	"log/slog"
	"time"

	"github.com/rabbitmq/amqp091-go"
	dto "github.com/streamingNotifyHub/internal/modules/adapters/in/events/Dto"
	"github.com/streamingNotifyHub/internal/modules/domains/entities/command"
	"github.com/streamingNotifyHub/internal/modules/domains/entities/email"
)

// Esperas entre intentos. Cortas: hay una persona mirando la pantalla del codigo.
var otpRetryDelays = []time.Duration{2 * time.Second, 5 * time.Second}

type sendOtp func(*command.AuthenticatedUserCommand) (email.EntityEmailOtpResponse, error)

// isOtpEmail distingue los correos de OTP: se publican directo a la cola, por el
// exchange por defecto (""). Las notificaciones llegan siempre por el exchange topic.
func isOtpEmail(message amqp091.Delivery) bool {
	return message.Exchange == ""
}

// handleOtpEmail envia el codigo y reintenta si el proveedor de correo falla.
//
// Siempre termina en Ack: el codigo caduca en minutos, asi que guardarlo en la DLQ
// no sirve. Y nunca escribe el cuerpo en el log, porque lleva el codigo y el correo.
func handleOtpEmail(message amqp091.Delivery, log *slog.Logger, send sendOtp) {
	defer message.Ack(false)

	var event dto.AuthEventDTO
	if err := json.Unmarshal(message.Body, &event); err != nil {
		log.Error("correo de OTP ilegible", "error", err)
		return
	}
	cmd := event.ToCommand()

	for attempt := 0; ; attempt++ {
		_, err := send(&cmd)
		if err == nil {
			log.Info("correo de OTP enviado", slog.Int("attempt", attempt+1))
			return
		}
		if attempt == len(otpRetryDelays) {
			log.Error("correo de OTP no enviado", "error", err, slog.Int("attempts", attempt+1))
			return
		}
		log.Warn("fallo el correo de OTP, se reintenta", "error", err)
		time.Sleep(otpRetryDelays[attempt])
	}
}
