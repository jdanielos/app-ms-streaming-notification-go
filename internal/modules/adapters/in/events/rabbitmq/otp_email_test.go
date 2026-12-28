package events

import (
	"errors"
	"log/slog"
	"testing"
	"time"

	"github.com/rabbitmq/amqp091-go"
	"github.com/streamingNotifyHub/internal/modules/domains/entities/command"
	"github.com/streamingNotifyHub/internal/modules/domains/entities/email"
)

type fakeAck struct{ acks, nacks int }

func (f *fakeAck) Ack(uint64, bool) error        { f.acks++; return nil }
func (f *fakeAck) Nack(uint64, bool, bool) error { f.nacks++; return nil }
func (f *fakeAck) Reject(uint64, bool) error     { f.nacks++; return nil }

func otpDelivery(ack *fakeAck, body string) amqp091.Delivery {
	return amqp091.Delivery{Acknowledger: ack, RoutingKey: "cola", Body: []byte(body)}
}

func TestOnlyDirectMessagesAreOtpEmails(t *testing.T) {
	if !isOtpEmail(amqp091.Delivery{RoutingKey: "cola"}) {
		t.Fatal("lo publicado directo a la cola es un correo de OTP")
	}
	if isOtpEmail(amqp091.Delivery{Exchange: "notifications_exchange_topic", RoutingKey: "notify.social.follow"}) {
		t.Fatal("lo que llega por el exchange topic es una notificacion")
	}
}

func TestOtpEmailRetriesUntilSent(t *testing.T) {
	otpRetryDelays = []time.Duration{0, 0}
	ack, calls := &fakeAck{}, 0
	handleOtpEmail(otpDelivery(ack, `{"email":"a@example.com","code":"123456"}`), slog.Default(),
		func(cmd *command.AuthenticatedUserCommand) (email.EntityEmailOtpResponse, error) {
			calls++
			if cmd.Email != "a@example.com" || cmd.Code != "123456" {
				t.Fatalf("datos perdidos: %+v", cmd)
			}
			if calls < 3 {
				return email.EntityEmailOtpResponse{}, errors.New("proveedor caido")
			}
			return email.EntityEmailOtpResponse{}, nil
		})
	if calls != 3 || ack.acks != 1 || ack.nacks != 0 {
		t.Fatalf("calls=%d ack=%+v", calls, ack)
	}
}

func TestOtpEmailGivesUpWithoutRequeue(t *testing.T) {
	otpRetryDelays = []time.Duration{0, 0}
	ack, calls := &fakeAck{}, 0
	handleOtpEmail(otpDelivery(ack, `{"code":"123456"}`), slog.Default(),
		func(*command.AuthenticatedUserCommand) (email.EntityEmailOtpResponse, error) {
			calls++
			return email.EntityEmailOtpResponse{}, errors.New("proveedor caido")
		})
	if calls != 3 || ack.acks != 1 || ack.nacks != 0 {
		t.Fatalf("calls=%d ack=%+v", calls, ack)
	}
}

func TestUnreadableOtpEmailIsDropped(t *testing.T) {
	ack := &fakeAck{}
	handleOtpEmail(otpDelivery(ack, `{`), slog.Default(),
		func(*command.AuthenticatedUserCommand) (email.EntityEmailOtpResponse, error) {
			t.Fatal("no debe enviarse")
			return email.EntityEmailOtpResponse{}, nil
		})
	if ack.acks != 1 {
		t.Fatalf("ack=%+v", ack)
	}
}
