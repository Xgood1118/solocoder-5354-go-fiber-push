package models

import "time"

type TemplateType string

const (
	TemplateTypeTransactional TemplateType = "transactional"
	TemplateTypeMarketing     TemplateType = "marketing"
	TemplateTypeBoth          TemplateType = "both"
)

type VariableSchema struct {
	Name     string `json:"name"`
	Type     string `json:"type"`
	Required bool   `json:"required"`
	Default  string `json:"default,omitempty"`
}

type ChannelContent struct {
	ChannelID   string `json:"channel_id"`
	ChannelType ChannelType `json:"channel_type"`
	Subject     string `json:"subject,omitempty"`
	Content     string `json:"content"`
	ContentType string `json:"content_type,omitempty"`
}

type Template struct {
	ID               string           `json:"id"`
	Name             string           `json:"name"`
	Type             TemplateType     `json:"type"`
	ChannelIDs       []string         `json:"channel_ids"`
	DefaultChannelID string           `json:"default_channel_id,omitempty"`
	Contents         []ChannelContent `json:"contents"`
	Variables        []VariableSchema `json:"variables"`
	CreatedAt        time.Time        `json:"created_at"`
	UpdatedAt        time.Time        `json:"updated_at"`
}

func (t *Template) GetContentForChannel(channelID string) *ChannelContent {
	for _, c := range t.Contents {
		if c.ChannelID == channelID {
			return &c
		}
	}
	for _, c := range t.Contents {
		if c.ChannelID == "" {
			return &c
		}
	}
	return nil
}
