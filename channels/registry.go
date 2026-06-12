package channels

import (
	"errors"
	"net/http"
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

	var sendErr *models.SendError
	if errors.As(err, &sendErr) {
		return sendErr.Type
	}

	switch {
	case errors.Is(err, models.ErrRateLimited):
		return models.FailureTypeRateLimited
	case errors.Is(err, models.ErrContentInvalid), errors.Is(err, models.ErrClientError):
		return models.FailureTypeContentError
	case errors.Is(err, models.ErrUserNotFound):
		return models.FailureTypeUserNotFound
	case errors.Is(err, models.ErrChannelUnavailable), errors.Is(err, models.ErrServerError):
		return models.FailureTypeChannelUnavailable
	}

	var statusErr *HTTPStatusError
	if errors.As(err, &statusErr) {
		switch {
		case statusErr.StatusCode == http.StatusTooManyRequests:
			return models.FailureTypeRateLimited
		case statusErr.StatusCode >= 400 && statusErr.StatusCode < 500:
			return models.FailureTypeContentError
		case statusErr.StatusCode >= 500:
			return models.FailureTypeChannelUnavailable
		}
	}

	return models.FailureTypeOther
}

type HTTPStatusError struct {
	StatusCode int
	Body       string
}

func (e *HTTPStatusError) Error() string {
	return "http status " + string(rune('0'+e.StatusCode/100)) + "xx"
}
