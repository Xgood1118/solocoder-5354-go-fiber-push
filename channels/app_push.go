package channels

import (
	"fmt"
	"time"

	"push-service/models"
	"github.com/go-resty/resty/v2"
)

type AppPushSender struct {
	client *resty.Client
}

func NewAppPushSender() *AppPushSender {
	client := resty.New().
		SetTimeout(10 * time.Second).
		SetRetryCount(2).
		SetRetryWaitTime(1 * time.Second).
		SetRetryMaxWaitTime(5 * time.Second)
	return &AppPushSender{client: client}
}

func (s *AppPushSender) Type() models.ChannelType {
	return models.ChannelTypeAppPush
}

func (s *AppPushSender) Send(channel *models.Channel, recipient *models.Recipient, subject, content string) error {
	if channel.AppPushConfig == nil {
		return fmt.Errorf("app push config is nil")
	}
	if len(recipient.DeviceTokens) == 0 {
		return fmt.Errorf("recipient has no device tokens")
	}

	cfg := channel.AppPushConfig

	switch cfg.Provider {
	case "jpush":
		return s.sendJPush(channel, recipient, subject, content)
	case "umeng":
		return s.sendUMeng(channel, recipient, subject, content)
	default:
		return s.sendGeneric(channel, recipient, subject, content)
	}
}

func (s *AppPushSender) sendJPush(channel *models.Channel, recipient *models.Recipient, subject, content string) error {
	cfg := channel.AppPushConfig

	url := "https://api.jpush.cn/v3/push"

	payload := map[string]interface{}{
		"platform": "all",
		"audience": map[string]interface{}{
			"registration_id": recipient.DeviceTokens,
		},
		"notification": map[string]interface{}{
			"alert": content,
			"android": map[string]interface{}{
				"alert":  content,
				"title":  subject,
				"builder_id": 1,
			},
			"ios": map[string]interface{}{
				"alert": map[string]interface{}{
					"title": subject,
					"body":  content,
				},
				"sound": "default",
				"badge": "+1",
			},
		},
		"options": map[string]interface{}{
			"sendno":     time.Now().Unix(),
			"time_to_live": 86400,
		},
	}

	resp, err := s.client.R().
		SetHeader("Content-Type", "application/json").
		SetBasicAuth(cfg.AppID, cfg.MasterSecret).
		SetBody(payload).
		Post(url)

	if err != nil {
		return fmt.Errorf("jpush error: %w", err)
	}
	if resp.StatusCode() >= 400 {
		return fmt.Errorf("jpush error: status=%d body=%s", resp.StatusCode(), resp.String())
	}
	return nil
}

func (s *AppPushSender) sendUMeng(channel *models.Channel, recipient *models.Recipient, subject, content string) error {
	cfg := channel.AppPushConfig

	url := fmt.Sprintf("https://msgapi.umeng.com/api/send?appkey=%s&timestamp=%d",
		cfg.AppID, time.Now().Unix())

	payload := map[string]interface{}{
		"type":      "unicast",
		"device_tokens": recipient.DeviceTokens[0],
		"payload": map[string]interface{}{
			"display_type": "notification",
			"body": map[string]interface{}{
				"ticker": subject,
				"title":  subject,
				"text":   content,
			},
		},
		"policy": map[string]interface{}{
			"expire_time": time.Now().Add(24 * time.Hour).Format("2006-01-02 15:04:05"),
		},
	}

	resp, err := s.client.R().
		SetHeader("Content-Type", "application/json").
		SetBody(payload).
		Post(url)

	if err != nil {
		return fmt.Errorf("umeng error: %w", err)
	}
	if resp.StatusCode() >= 400 {
		return fmt.Errorf("umeng error: status=%d body=%s", resp.StatusCode(), resp.String())
	}
	return nil
}

func (s *AppPushSender) sendGeneric(channel *models.Channel, recipient *models.Recipient, subject, content string) error {
	cfg := channel.AppPushConfig

	url := fmt.Sprintf("https://api.%s/push", cfg.Provider)

	payload := map[string]interface{}{
		"app_id":       cfg.AppID,
		"master_secret": cfg.MasterSecret,
		"tokens":       recipient.DeviceTokens,
		"title":        subject,
		"content":      content,
	}

	resp, err := s.client.R().
		SetHeader("Content-Type", "application/json").
		SetBody(payload).
		Post(url)

	if err != nil {
		return fmt.Errorf("app push generic error: %w", err)
	}
	if resp.StatusCode() >= 400 {
		return fmt.Errorf("app push error: status=%d body=%s", resp.StatusCode(), resp.String())
	}
	return nil
}
