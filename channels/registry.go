package channels

import (
	"errors"
	"sync"

	"push-service/models"
)

var (
	ErrChannelNotFound = errors.New("channel not found")
	ErrChannelDisabled = errors.New("channel is disabled")
)

type Sender interface {
	Send(channel *models.Channel, recipient *models.Recipient, subject, content string) error
	Type() models.ChannelType
}

type Registry struct {
	senders  map[models.ChannelType]Sender
	channels map[string]*models.Channel
	mu       sync.RWMutex
}

func NewRegistry() *Registry {
	return &Registry{
		senders:  make(map[models.ChannelType]Sender),
		channels: make(map[string]*models.Channel),
	}
}

func (r *Registry) RegisterSender(sender Sender) {
	r.senders[sender.Type()] = sender
}

func (r *Registry) GetSender(channelType models.ChannelType) (Sender, bool) {
	s, ok := r.senders[channelType]
	return s, ok
}

func (r *Registry) AddChannel(channel *models.Channel) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.channels[channel.ID] = channel
}

func (r *Registry) GetChannel(id string) (*models.Channel, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	c, ok := r.channels[id]
	return c, ok
}

func (r *Registry) UpdateChannel(channel *models.Channel) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.channels[channel.ID] = channel
}

func (r *Registry) ListChannels() []*models.Channel {
	r.mu.RLock()
	defer r.mu.RUnlock()
	result := make([]*models.Channel, 0, len(r.channels))
	for _, c := range r.channels {
		result = append(result, c)
	}
	return result
}

func (r *Registry) GetChannelsByIDs(ids []string) []*models.Channel {
	r.mu.RLock()
	defer r.mu.RUnlock()
	result := make([]*models.Channel, 0, len(ids))
	for _, id := range ids {
		if c, ok := r.channels[id]; ok {
			result = append(result, c)
		}
	}
	return result
}

func (r *Registry) LoadChannels(channels []*models.Channel) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, c := range channels {
		r.channels[c.ID] = c
	}
}

type SendResult struct {
	Success    bool
	Err        error
	FailureType models.FailureType
	ChannelID  string
}

func (r *Registry) Send(channelID string, recipient *models.Recipient, subject, content string) SendResult {
	channel, ok := r.GetChannel(channelID)
	if !ok {
		return SendResult{
			Success:     false,
			Err:         ErrChannelNotFound,
			FailureType: models.FailureTypeOther,
			ChannelID:   channelID,
		}
	}

	if !channel.IsAvailable() {
		return SendResult{
			Success:     false,
			Err:         ErrChannelDisabled,
			FailureType: models.FailureTypeChannelUnavailable,
			ChannelID:   channelID,
		}
	}

	sender, ok := r.GetSender(channel.Type)
	if !ok {
		return SendResult{
			Success:     false,
			Err:         errors.New("sender not found for channel type: " + string(channel.Type)),
			FailureType: models.FailureTypeOther,
			ChannelID:   channelID,
		}
	}

	err := sender.Send(channel, recipient, subject, content)
	if err != nil {
		return SendResult{
			Success:     false,
			Err:         err,
			FailureType: classifyError(err),
			ChannelID:   channelID,
		}
	}

	return SendResult{
		Success:    true,
		ChannelID:  channelID,
	}
}

func classifyError(err error) models.FailureType {
	if err == nil {
		return ""
	}
	errStr := err.Error()
	if containsAny(errStr, "rate limit", "throttl", "429", "too many") {
		return models.FailureTypeRateLimited
	}
	if containsAny(errStr, "render", "template", "invalid content", "content error") {
		return models.FailureTypeContentError
	}
	if containsAny(errStr, "user not found", "invalid user", "recipient not found") {
		return models.FailureTypeUserNotFound
	}
	if containsAny(errStr, "connection", "timeout", "unavailable", "500", "502", "503", "504") {
		return models.FailureTypeChannelUnavailable
	}
	return models.FailureTypeOther
}

func containsAny(s string, substrs ...string) bool {
	for _, sub := range substrs {
		if len(sub) <= len(s) && (s == sub || contains(s, sub)) {
			return true
		}
	}
	return false
}

func contains(s, substr string) bool {
	for i := 0; i <= len(s)-len(substr); i++ {
		if s[i:i+len(substr)] == substr {
			return true
		}
	}
	return false
}
