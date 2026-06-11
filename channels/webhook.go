package channels

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"fmt"
	"strconv"
	"time"

	"push-service/models"
	"github.com/go-resty/resty/v2"
)

type WebhookSender struct {
	client *resty.Client
}

func NewWebhookSender() *WebhookSender {
	client := resty.New().
		SetTimeout(10 * time.Second).
		SetRetryCount(3).
		SetRetryWaitTime(1 * time.Second).
		SetRetryMaxWaitTime(5 * time.Second)
	return &WebhookSender{client: client}
}

func (s *WebhookSender) Type() models.ChannelType {
	return models.ChannelTypeWebhook
}

func (s *WebhookSender) Send(channel *models.Channel, recipient *models.Recipient, subject, content string) error {
	if channel.WebhookConfig == nil {
		return fmt.Errorf("webhook config is nil")
	}

	cfg := channel.WebhookConfig
	timestamp := strconv.FormatInt(time.Now().Unix(), 10)
	signature := signWebhook(cfg.SignSecret, timestamp, content)

	payload := map[string]interface{}{
		"timestamp": timestamp,
		"subject":   subject,
		"content":   content,
		"recipient": map[string]interface{}{
			"id":              recipient.ID,
			"external_user_id": recipient.ExternalUserID,
			"email":           recipient.Email,
			"phone":           recipient.Phone,
		},
	}

	resp, err := s.client.R().
		SetHeader("Content-Type", "application/json").
		SetHeader("X-Signature", signature).
		SetHeader("X-Timestamp", timestamp).
		SetBody(payload).
		Post(cfg.URL)

	if err != nil {
		return fmt.Errorf("webhook request error: %w", err)
	}

	statusCode := resp.StatusCode()
	if statusCode >= 200 && statusCode < 300 {
		return nil
	}

	if statusCode >= 400 && statusCode < 500 {
		return fmt.Errorf("webhook client error (4xx): status=%d body=%s", statusCode, resp.String())
	}

	return fmt.Errorf("webhook server error (5xx): status=%d body=%s", statusCode, resp.String())
}

func signWebhook(secret, timestamp, content string) string {
	if secret == "" {
		return ""
	}
	h := hmac.New(sha256.New, []byte(secret))
	h.Write([]byte(timestamp + "\n" + content))
	return base64.StdEncoding.EncodeToString(h.Sum(nil))
}
