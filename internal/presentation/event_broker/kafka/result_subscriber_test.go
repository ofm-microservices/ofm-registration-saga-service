package kafka

import (
	"context"
	"testing"

	"github.com/ofm-microservices/ofm-common/pkg/logging"
	app "registration-saga-service/internal/application"
	"registration-saga-service/internal/domain"
)

func TestMailResultForMissingSessionIsAcknowledgedAsStale(t *testing.T) {
	logger, err := logging.New("registration-saga-service-test", "test", "error")
	if err != nil {
		t.Fatalf("create logger: %v", err)
	}
	service := &mailResultServiceStub{mailResultErr: domain.ErrSessionNotFound}
	subscriber := &resultSubscriber{service: service, log: logger}

	err = subscriber.mail(context.Background(), "mail.send.result", []byte(`{"session_id":"expired-session","status":"success"}`))
	if err != nil {
		t.Fatalf("mail result for missing session returned error %v; stale Kafka record should be acknowledged", err)
	}
	if service.mailResultCalls != 1 {
		t.Fatalf("HandleMailSendResult calls = %d, want 1", service.mailResultCalls)
	}
}

type mailResultServiceStub struct {
	mailResultErr   error
	mailResultCalls int
}

func (*mailResultServiceStub) Start(context.Context, domain.StartRegistrationParams) (*domain.StartRegistrationResult, error) {
	return nil, nil
}

func (*mailResultServiceStub) VerifyEmail(context.Context, domain.VerifyEmailParams) (*domain.VerifyEmailResult, error) {
	return nil, nil
}

func (*mailResultServiceStub) GetRegistrationStatus(context.Context, string, string) (*domain.RegistrationStatus, error) {
	return nil, nil
}

func (*mailResultServiceStub) HandleUserCreateResult(context.Context, app.UserCreateResult) error {
	return nil
}

func (*mailResultServiceStub) HandleAuthCreatePendingResult(context.Context, app.AuthCreatePendingResult) error {
	return nil
}

func (s *mailResultServiceStub) HandleMailSendResult(context.Context, app.MailSendResult) error {
	s.mailResultCalls++
	return s.mailResultErr
}
