package models

import "time"

type IMAccounts struct {
	Feishu   string `json:"feishu,omitempty"`
	Dingtalk string `json:"dingtalk,omitempty"`
	WeCom    string `json:"wecom,omitempty"`
	Slack    string `json:"slack,omitempty"`
}

type ChannelPreference struct {
	ChannelID  string `json:"channel_id"`
	Enabled    bool   `json:"enabled"`
	Priority   int    `json:"priority"`
}

type Recipient struct {
	ID            string              `json:"id"`
	ExternalUserID string             `json:"external_user_id"`
	Email         string              `json:"email,omitempty"`
	Phone         string              `json:"phone,omitempty"`
	DeviceTokens  []string            `json:"device_tokens,omitempty"`
	IMAccounts    IMAccounts          `json:"im_accounts,omitempty"`
	Preferences   []ChannelPreference `json:"preferences,omitempty"`
	CreatedAt     time.Time           `json:"created_at"`
	UpdatedAt     time.Time           `json:"updated_at"`
}

func (r *Recipient) GetPreferredChannels(availableChannelIDs []string) []string {
	var result []string
	channelSet := make(map[string]bool)
	for _, id := range availableChannelIDs {
		channelSet[id] = true
	}

	for _, pref := range r.Preferences {
		if pref.Enabled && channelSet[pref.ChannelID] {
			result = append(result, pref.ChannelID)
		}
	}

	if len(result) == 0 {
		for _, id := range availableChannelIDs {
			result = append(result, id)
		}
	}
	return result
}
