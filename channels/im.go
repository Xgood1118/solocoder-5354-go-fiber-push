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

type IMSender struct {
	client *resty.Client
}

func NewIMSender() *IMSender {
	client := resty.New().
		SetTimeout(10 * time.Second).
		SetRetryCount(2).
		SetRetryWaitTime(1 * time.Second).
		SetRetryMaxWaitTime(3 * time.Second)
	return &IMSender{client: client}
}

func (s *IMSender) Type() models.ChannelType {
	return models.ChannelTypeIM
}

func (s *IMSender) Send(channel *models.Channel, recipient *models.Recipient, subject, content string) error {
	if channel.IMConfig == nil {
		return fmt.Errorf("im config is nil")
	}

	cfg := channel.IMConfig

	switch cfg.Provider {
	case "feishu":
		return s.sendFeishu(channel, recipient, subject, content)
	case "dingtalk":
		return s.sendDingTalk(channel, recipient, subject, content)
	case "wecom":
		return s.sendWeCom(channel, recipient, subject, content)
	default:
		return fmt.Errorf("unsupported IM provider: %s", cfg.Provider)
	}
}

func (s *IMSender) sendFeishu(channel *models.Channel, recipient *models.Recipient, subject, content string) error {
	cfg := channel.IMConfig
	timestamp := strconv.FormatInt(time.Now().Unix(), 10)
	sign := s.signFeishu(cfg.Secret, timestamp)

	url := fmt.Sprintf("https://open.feishu.cn/open-apis/bot/v2/hook/%s", cfg.Token)

	msgType := "text"
	msgContent := map[string]interface{}{
		"text": content,
	}

	if len(content) > 100 {
		msgType = "post"
		msgContent = map[string]interface{}{
			"post": map[string]interface{}{
				"zh_cn": map[string]interface{}{
					"title": subject,
					"content": [][]map[string]interface{}{
						{
							{"tag": "text", "text": content},
						},
					},
				},
			},
		}
	}

	payload := map[string]interface{}{
		"timestamp": timestamp,
		"sign":      sign,
		"msg_type":  msgType,
		"content":   msgContent,
	}

	if recipient.IMAccounts.Feishu != "" {
		payload["receive_id"] = recipient.IMAccounts.Feishu
	}

	resp, err := s.client.R().
		SetHeader("Content-Type", "application/json").
		SetBody(payload).
		Post(url)

	if err != nil {
		return fmt.Errorf("feishu webhook error: %w", err)
	}

	if resp.StatusCode() >= 400 {
		return fmt.Errorf("feishu error: status=%d body=%s", resp.StatusCode(), resp.String())
	}
	return nil
}

func (s *IMSender) signFeishu(secret, timestamp string) string {
	if secret == "" {
		return ""
	}
	stringToSign := timestamp + "\n" + secret
	h := hmac.New(sha256.New, []byte(stringToSign))
	return base64.StdEncoding.EncodeToString(h.Sum(nil))
}

func (s *IMSender) sendDingTalk(channel *models.Channel, recipient *models.Recipient, subject, content string) error {
	cfg := channel.IMConfig
	timestamp := strconv.FormatInt(time.Now().UnixMilli(), 10)
	sign := s.signDingTalk(cfg.Secret, timestamp)

	url := fmt.Sprintf("https://oapi.dingtalk.com/robot/send?access_token=%s&timestamp=%s&sign=%s",
		cfg.Token, timestamp, sign)

	payload := map[string]interface{}{
		"msgtype": "text",
		"text": map[string]interface{}{
			"content": content,
		},
	}

	if recipient.IMAccounts.Dingtalk != "" {
		payload["at"] = map[string]interface{}{
			"atUserIds": []string{recipient.IMAccounts.Dingtalk},
		}
	}

	resp, err := s.client.R().
		SetHeader("Content-Type", "application/json").
		SetBody(payload).
		Post(url)

	if err != nil {
		return fmt.Errorf("dingtalk webhook error: %w", err)
	}

	if resp.StatusCode() >= 400 {
		return fmt.Errorf("dingtalk error: status=%d body=%s", resp.StatusCode(), resp.String())
	}
	return nil
}

func (s *IMSender) signDingTalk(secret, timestamp string) string {
	if secret == "" {
		return ""
	}
	stringToSign := timestamp + "\n" + secret
	h := hmac.New(sha256.New, []byte(secret))
	h.Write([]byte(stringToSign))
	return base64.StdEncoding.EncodeToString(h.Sum(nil))
}

func (s *IMSender) sendWeCom(channel *models.Channel, recipient *models.Recipient, subject, content string) error {
	cfg := channel.IMConfig

	url := fmt.Sprintf("https://qyapi.weixin.qq.com/cgi-bin/webhook/send?key=%s", cfg.Token)

	payload := map[string]interface{}{
		"msgtype": "text",
		"text": map[string]interface{}{
			"content": content,
		},
	}

	resp, err := s.client.R().
		SetHeader("Content-Type", "application/json").
		SetBody(payload).
		Post(url)

	if err != nil {
		return fmt.Errorf("wecom webhook error: %w", err)
	}

	if resp.StatusCode() >= 400 {
		return fmt.Errorf("wecom error: status=%d body=%s", resp.StatusCode(), resp.String())
	}
	return nil
}
