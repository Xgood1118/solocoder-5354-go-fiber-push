package channels

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"strconv"
	"testing"
	"time"

	"push-service/models"
)

func TestSignWebhook(t *testing.T) {
	secret := "mysecret"
	timestamp := strconv.FormatInt(1234567890, 10)
	content := "test content"

	sig := signWebhook(secret, timestamp, content)
	if sig == "" {
		t.Fatal("expected non-empty signature")
	}

	h := hmac.New(sha256.New, []byte(secret))
	h.Write([]byte(timestamp + "\n" + content))
	expected := base64.StdEncoding.EncodeToString(h.Sum(nil))

	if sig != expected {
		t.Fatalf("signature mismatch: got %s, expected %s", sig, expected)
	}
}

func TestSignWebhook_EmptySecret(t *testing.T) {
	sig := signWebhook("", "123456", "content")
	if sig != "" {
		t.Fatalf("expected empty signature for empty secret, got %s", sig)
	}
}

func TestClassifyError(t *testing.T) {
	tests := []struct {
		name     string
		errMsg   string
		wantType models.FailureType
	}{
		{"rate limit", "rate limit exceeded", models.FailureTypeRateLimited},
		{"throttled", "throttled request", models.FailureTypeRateLimited},
		{"429 too many", "429 too many requests", models.FailureTypeRateLimited},
		{"template render", "template render error", models.FailureTypeContentError},
		{"invalid content", "invalid content format", models.FailureTypeContentError},
		{"user not found", "user not found in system", models.FailureTypeUserNotFound},
		{"recipient not found", "recipient not found", models.FailureTypeUserNotFound},
		{"connection", "connection refused error", models.FailureTypeChannelUnavailable},
		{"timeout", "request timeout occurred", models.FailureTypeChannelUnavailable},
		{"500 error", "500 internal server error", models.FailureTypeChannelUnavailable},
		{"502 error", "502 bad gateway", models.FailureTypeChannelUnavailable},
		{"503 error", "503 service unavailable", models.FailureTypeChannelUnavailable},
		{"504 error", "504 gateway timeout", models.FailureTypeChannelUnavailable},
		{"other error", "some random error", models.FailureTypeOther},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := &testError{msg: tt.errMsg}
			got := classifyError(err)
			if got != tt.wantType {
				t.Errorf("classifyError(%q) = %v, want %v", tt.errMsg, got, tt.wantType)
			}
		})
	}

	t.Run("nil error returns empty", func(t *testing.T) {
		got := classifyError(nil)
		if got != "" {
			t.Errorf("classifyError(nil) = %v, want empty string", got)
		}
	})
}

type testError struct {
	msg string
}

func (e *testError) Error() string {
	return e.msg
}

func TestRegistry_AddGetChannel(t *testing.T) {
	reg := NewRegistry()

	ch := &models.Channel{
		ID:     "ch1",
		Type:   models.ChannelTypeEmail,
		Name:   "Test Email",
		Status: models.ChannelStatusActive,
	}

	reg.AddChannel(ch)

	got, ok := reg.GetChannel("ch1")
	if !ok {
		t.Fatal("expected channel to be found")
	}
	if got.ID != "ch1" {
		t.Fatalf("expected channel ID ch1, got %s", got.ID)
	}

	_, ok = reg.GetChannel("nonexistent")
	if ok {
		t.Fatal("expected channel not to be found")
	}
}

func TestRegistry_ListChannels(t *testing.T) {
	reg := NewRegistry()

	reg.AddChannel(&models.Channel{ID: "ch1", Type: models.ChannelTypeEmail})
	reg.AddChannel(&models.Channel{ID: "ch2", Type: models.ChannelTypeSMS})

	channels := reg.ListChannels()
	if len(channels) != 2 {
		t.Fatalf("expected 2 channels, got %d", len(channels))
	}
}

func TestRegistry_GetChannelsByIDs(t *testing.T) {
	reg := NewRegistry()

	reg.AddChannel(&models.Channel{ID: "ch1", Type: models.ChannelTypeEmail})
	reg.AddChannel(&models.Channel{ID: "ch2", Type: models.ChannelTypeSMS})
	reg.AddChannel(&models.Channel{ID: "ch3", Type: models.ChannelTypeWebhook})

	result := reg.GetChannelsByIDs([]string{"ch1", "ch3", "ch999"})
	if len(result) != 2 {
		t.Fatalf("expected 2 channels, got %d", len(result))
	}
}

func TestRegistry_SenderRegistration(t *testing.T) {
	reg := NewRegistry()

	emailSender := NewEmailSender()
	reg.RegisterSender(emailSender)

	sender, ok := reg.GetSender(models.ChannelTypeEmail)
	if !ok {
		t.Fatal("expected email sender to be registered")
	}
	if sender.Type() != models.ChannelTypeEmail {
		t.Fatalf("expected email type, got %s", sender.Type())
	}

	_, ok = reg.GetSender(models.ChannelTypeSMS)
	if ok {
		t.Fatal("expected sms sender to not be registered")
	}
}

func TestChannel_IsAvailable(t *testing.T) {
	ch := &models.Channel{
		Status: models.ChannelStatusActive,
	}

	if !ch.IsAvailable() {
		t.Fatal("expected active channel to be available")
	}

	ch.Status = models.ChannelStatusDisabled
	if ch.IsAvailable() {
		t.Fatal("expected disabled channel to be unavailable")
	}

	ch.Status = models.ChannelStatusActive
	futureTime := time.Now().Add(1 * time.Hour)
	ch.DisabledUntil = &futureTime
	if ch.IsAvailable() {
		t.Fatal("expected temporarily disabled channel to be unavailable")
	}

	pastTime := time.Now().Add(-1 * time.Hour)
	ch.DisabledUntil = &pastTime
	if !ch.IsAvailable() {
		t.Fatal("channel with expired disable time should be available")
	}
}

func TestChannel_DisableForDuration(t *testing.T) {
	ch := &models.Channel{
		Status: models.ChannelStatusActive,
	}

	ch.DisableForDuration(30 * time.Minute)

	if ch.DisabledUntil == nil {
		t.Fatal("expected DisabledUntil to be set")
	}

	expected := time.Now().Add(30 * time.Minute)
	if ch.DisabledUntil.After(expected.Add(1 * time.Second)) {
		t.Fatal("DisabledUntil too far in the future")
	}
	if ch.DisabledUntil.Before(expected.Add(-1 * time.Second)) {
		t.Fatal("DisabledUntil too far in the past")
	}

	if ch.IsAvailable() {
		t.Fatal("channel should be unavailable after disable")
	}
}

func TestWebhookSender_Type(t *testing.T) {
	sender := NewWebhookSender()
	if sender.Type() != models.ChannelTypeWebhook {
		t.Fatalf("expected webhook type, got %s", sender.Type())
	}
}

func TestEmailSender_Type(t *testing.T) {
	sender := NewEmailSender()
	if sender.Type() != models.ChannelTypeEmail {
		t.Fatalf("expected email type, got %s", sender.Type())
	}
}

func TestSMSSender_Type(t *testing.T) {
	sender := NewSMSSender()
	if sender.Type() != models.ChannelTypeSMS {
		t.Fatalf("expected sms type, got %s", sender.Type())
	}
}

func TestIMSender_Type(t *testing.T) {
	sender := NewIMSender()
	if sender.Type() != models.ChannelTypeIM {
		t.Fatalf("expected im type, got %s", sender.Type())
	}
}

func TestAppPushSender_Type(t *testing.T) {
	sender := NewAppPushSender()
	if sender.Type() != models.ChannelTypeAppPush {
		t.Fatalf("expected app_push type, got %s", sender.Type())
	}
}

func TestRegistry_Send_ChannelNotFound(t *testing.T) {
	reg := NewRegistry()

	result := reg.Send("nonexistent", &models.Recipient{}, "subj", "content")
	if result.Success {
		t.Fatal("expected failure for nonexistent channel")
	}
	if result.FailureType != models.FailureTypeOther {
		t.Fatalf("expected FailureTypeOther, got %v", result.FailureType)
	}
}

func TestRegistry_Send_ChannelDisabled(t *testing.T) {
	reg := NewRegistry()

	ch := &models.Channel{
		ID:     "ch1",
		Type:   models.ChannelTypeEmail,
		Status: models.ChannelStatusDisabled,
	}
	reg.AddChannel(ch)

	result := reg.Send("ch1", &models.Recipient{}, "subj", "content")
	if result.Success {
		t.Fatal("expected failure for disabled channel")
	}
	if result.FailureType != models.FailureTypeChannelUnavailable {
		t.Fatalf("expected FailureTypeChannelUnavailable, got %v", result.FailureType)
	}
}

func TestRegistry_Send_NoSender(t *testing.T) {
	reg := NewRegistry()

	ch := &models.Channel{
		ID:     "ch1",
		Type:   models.ChannelTypeEmail,
		Status: models.ChannelStatusActive,
	}
	reg.AddChannel(ch)

	result := reg.Send("ch1", &models.Recipient{}, "subj", "content")
	if result.Success {
		t.Fatal("expected failure when no sender registered")
	}
}
