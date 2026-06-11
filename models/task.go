package models

import "time"

type TaskPriority string

const (
	PriorityHigh   TaskPriority = "high"
	PriorityNormal TaskPriority = "normal"
	PriorityLow    TaskPriority = "low"
)

type TaskStatus string

const (
	TaskStatusPending    TaskStatus = "pending"
	TaskStatusProcessing TaskStatus = "processing"
	TaskStatusSent       TaskStatus = "sent"
	TaskStatusFailed     TaskStatus = "failed"
	TaskStatusDead       TaskStatus = "dead"
)

type FailureType string

const (
	FailureTypeChannelUnavailable FailureType = "channel_unavailable"
	FailureTypeContentError       FailureType = "content_error"
	FailureTypeUserNotFound       FailureType = "user_not_found"
	FailureTypeRateLimited        FailureType = "rate_limited"
	FailureTypeOther              FailureType = "other"
)

type Attempt struct {
	AttemptNum  int         `json:"attempt_num"`
	ChannelID   string      `json:"channel_id"`
	ChannelType ChannelType `json:"channel_type"`
	RecipientID string      `json:"recipient_id"`
	Status      TaskStatus  `json:"status"`
	FailureType FailureType `json:"failure_type,omitempty"`
	ErrorMsg    string      `json:"error_msg,omitempty"`
	SentAt      *time.Time  `json:"sent_at,omitempty"`
}

type RecipientResult struct {
	RecipientID string      `json:"recipient_id"`
	Status      TaskStatus  `json:"status"`
	ChannelID   string      `json:"channel_id,omitempty"`
	ChannelType ChannelType `json:"channel_type,omitempty"`
	FailureType FailureType `json:"failure_type,omitempty"`
	ErrorMsg    string      `json:"error_msg,omitempty"`
}

type Task struct {
	ID                string                 `json:"id"`
	TemplateID        string                 `json:"template_id"`
	RecipientIDs      []string               `json:"recipient_ids"`
	Variables         map[string]interface{} `json:"variables"`
	ChannelOverrides  []string               `json:"channel_overrides,omitempty"`
	Priority          TaskPriority           `json:"priority"`
	Status            TaskStatus             `json:"status"`
	Attempts          []Attempt              `json:"attempts,omitempty"`
	RecipientResults  []RecipientResult      `json:"recipient_results,omitempty"`
	MaxRetries        int                    `json:"max_retries"`
	NextRetryAt       *time.Time             `json:"next_retry_at,omitempty"`
	FailureReason     string                 `json:"failure_reason,omitempty"`
	FailureType       FailureType            `json:"failure_type,omitempty"`
	EnqueuedAt        time.Time              `json:"enqueued_at"`
	UpdatedAt         time.Time              `json:"updated_at"`
	SentAt            *time.Time             `json:"sent_at,omitempty"`
}

func (t *Task) AttemptCount() int {
	return len(t.Attempts)
}

func (t *Task) ShouldRetry() bool {
	return t.AttemptCount() < t.MaxRetries
}
