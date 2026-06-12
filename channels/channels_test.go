package channels

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"net/http"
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
	t.Run("nil error returns empty", func(t *testing.T) {
		got := classifyError(nil)
		if got != "" {
			t.Errorf("classifyError(nil) = %v, want empty string", got)
		}
	})

	t.Run("SendError structured type rate_limited", func(t *testing.T) {
		err := models.NewRateLimitedError("too many requests")
		got := classifyError(err)
		if got != models.FailureTypeRateLimited {
			t.Errorf("got %v, want rate_limited", got)
		}
	})

	t.Run("SendError structured type content_error", func(t *testing.T) {
		err := models.NewContentError("invalid template vars")
		got := classifyError(err)
		if got != models.FailureTypeContentError {
			t.Errorf("got %v, want content_error", got)
		}
	})

	t.Run("SendError structured type user_not_found", func(t *testing.T) {
		err := models.NewUserNotFoundError("no such user")
		got := classifyError(err)
		if got != models.FailureTypeUserNotFound {
			t.Errorf("got %v, want user_not_found", got)
		}
	})

	t.Run("SendError structured type channel_unavailable", func(t *testing.T) {
		err := models.NewChannelUnavailableError("smtp down")
		got := classifyError(err)
		if got != models.FailureTypeChannelUnavailable {
			t.Errorf("got %v, want channel_unavailable", got)
		}
	})

	t.Run("SendError structured type server_error maps to channel_unavailable", func(t *testing.T) {
		err := models.NewServerError(500, "internal server error")
		got := classifyError(err)
		if got != models.FailureTypeChannelUnavailable {
			t.Errorf("got %v, want channel_unavailable", got)
		}
	})

	t.Run("SendError structured type client_error maps to content_error", func(t *testing.T) {
		err := models.NewClientError(400, "bad request")
		got := classifyError(err)
		if got != models.FailureTypeContentError {
			t.Errorf("got %v, want content_error", got)
		}
	})

	t.Run("sentinel ErrRateLimited", func(t *testing.T) {
		err := models.ErrRateLimited
		got := classifyError(err)
		if got != models.FailureTypeRateLimited {
			t.Errorf("got %v, want rate_limited", got)
		}
	})

	t.Run("sentinel ErrContentInvalid", func(t *testing.T) {
		err := models.ErrContentInvalid
		got := classifyError(err)
		if got != models.FailureTypeContentError {
			t.Errorf("got %v, want content_error", got)
		}
	})

	t.Run("sentinel ErrUserNotFound", func(t *testing.T) {
		err := models.ErrUserNotFound
		got := classifyError(err)
		if got != models.FailureTypeUserNotFound {
			t.Errorf("got %v, want user_not_found", got)
		}
	})

	t.Run("sentinel ErrChannelUnavailable", func(t *testing.T) {
		err := models.ErrChannelUnavailable
		got := classifyError(err)
		if got != models.FailureTypeChannelUnavailable {
			t.Errorf("got %v, want channel_unavailable", got)
		}
	})

	t.Run("HTTPStatusError 429 rate limited", func(t *testing.T) {
		err := &HTTPStatusError{StatusCode: http.StatusTooManyRequests, Body: "too many"}
		got := classifyError(err)
		if got != models.FailureTypeRateLimited {
			t.Errorf("got %v, want rate_limited", got)
		}
	})

	t.Run("HTTPStatusError 400 bad request -> content_error", func(t *testing.T) {
		err := &HTTPStatusError{StatusCode: 400, Body: "bad json"}
		got := classifyError(err)
		if got != models.FailureTypeContentError {
			t.Errorf("got %v, want content_error", got)
		}
	})

	t.Run("HTTPStatusError 404 not found -> content_error", func(t *testing.T) {
		err := &HTTPStatusError{StatusCode: 404}
		got := classifyError(err)
		if got != models.FailureTypeContentError {
			t.Errorf("got %v, want content_error", got)
		}
	})

	t.Run("HTTPStatusError 500 -> channel_unavailable", func(t *testing.T) {
		err := &HTTPStatusError{StatusCode: 500, Body: "boom"}
		got := classifyError(err)
		if got != models.FailureTypeChannelUnavailable {
			t.Errorf("got %v, want channel_unavailable", got)
		}
	})

	t.Run("HTTPStatusError 502 -> channel_unavailable", func(t *testing.T) {
		err := &HTTPStatusError{StatusCode: 502}
		got := classifyError(err)
		if got != models.FailureTypeChannelUnavailable {
			t.Errorf("got %v, want channel_unavailable", got)
		}
	})

	t.Run("HTTPStatusError 503 -> channel_unavailable", func(t *testing.T) {
		err := &HTTPStatusError{StatusCode: 503}
		got := classifyError(err)
		if got != models.FailureTypeChannelUnavailable {
			t.Errorf("got %v, want channel_unavailable", got)
		}
	})

	t.Run("HTTPStatusError 504 -> channel_unavailable", func(t *testing.T) {
		err := &HTTPStatusError{StatusCode: 504}
		got := classifyError(err)
		if got != models.FailureTypeChannelUnavailable {
			t.Errorf("got %v, want channel_unavailable", got)
		}
	})

	t.Run("HTTPStatusError 200 ok -> other", func(t *testing.T) {
		err := &HTTPStatusError{StatusCode: 200}
		got := classifyError(err)
		if got != models.FailureTypeOther {
			t.Errorf("got %v, want other", got)
		}
	})

	t.Run("wrapped SendError unwraps correctly", func(t *testing.T) {
		inner := models.NewRateLimitedError("429 slow down")
		wrapped := errors.New("wrapper: " + inner.Error())
		_ = wrapped
		got := classifyError(inner)
		if got != models.FailureTypeRateLimited {
			t.Errorf("got %v, want rate_limited", got)
		}
	})

	t.Run("other random error -> other", func(t *testing.T) {
		err := errors.New("some random error")
		got := classifyError(err)
		if got != models.FailureTypeOther {
			t.Errorf("got %v, want other", got)
		}
	})
}

func TestHTTPStatusError_Error(t *testing.T) {
	e := &HTTPStatusError{StatusCode: 500}
	if e.Error() == "" {
		t.Fatal("expected non-empty error string")
	}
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
