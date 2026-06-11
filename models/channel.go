package models

import "time"

type ChannelType string

const (
	ChannelTypeEmail   ChannelType = "email"
	ChannelTypeSMS     ChannelType = "sms"
	ChannelTypeWebhook ChannelType = "webhook"
	ChannelTypeIM      ChannelType = "im"
	ChannelTypeAppPush ChannelType = "app_push"
)

type ChannelStatus string

const (
	ChannelStatusActive   ChannelStatus = "active"
	ChannelStatusDisabled ChannelStatus = "disabled"
)

type EmailConfig struct {
	Host string `json:"host"`
	Port int    `json:"port"`
	User string `json:"user"`
	Pass string `json:"pass"`
	From string `json:"from"`
}

type SMSConfig struct {
	Provider    string `json:"provider"`
	AccessKey   string `json:"access_key"`
	SecretKey   string `json:"secret_key"`
	SignName    string `json:"sign_name"`
	TemplateCode string `json:"template_code"`
	Region      string `json:"region"`
}

type WebhookConfig struct {
	URL         string `json:"url"`
	SignSecret  string `json:"sign_secret"`
}

type IMConfig struct {
	Provider string `json:"provider"`
	Token    string `json:"token"`
	Secret   string `json:"secret"`
}

type AppPushConfig struct {
	Provider     string `json:"provider"`
	AppID        string `json:"app_id"`
	MasterSecret string `json:"master_secret"`
}

type Channel struct {
	ID             string         `json:"id"`
	Type           ChannelType    `json:"type"`
	Name           string         `json:"name"`
	Status         ChannelStatus  `json:"status"`
	DisabledUntil  *time.Time     `json:"disabled_until,omitempty"`
	LastSentAt     *time.Time     `json:"last_sent_at,omitempty"`
	TotalSent      int64          `json:"total_sent"`
	TotalFailed    int64          `json:"total_failed"`
	EmailConfig    *EmailConfig   `json:"email_config,omitempty"`
	SMSConfig      *SMSConfig     `json:"sms_config,omitempty"`
	WebhookConfig  *WebhookConfig `json:"webhook_config,omitempty"`
	IMConfig       *IMConfig      `json:"im_config,omitempty"`
	AppPushConfig  *AppPushConfig `json:"app_push_config,omitempty"`
	CreatedAt      time.Time      `json:"created_at"`
	UpdatedAt      time.Time      `json:"updated_at"`
}

func (c *Channel) IsAvailable() bool {
	if c.Status == ChannelStatusDisabled {
		return false
	}
	if c.DisabledUntil != nil && time.Now().Before(*c.DisabledUntil) {
		return false
	}
	return true
}

func (c *Channel) DisableForDuration(d time.Duration) {
	until := time.Now().Add(d)
	c.DisabledUntil = &until
}
