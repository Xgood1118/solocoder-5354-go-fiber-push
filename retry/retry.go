package retry

import (
	"sync"
	"time"

	"push-service/models"
	"push-service/queue"
	"go.uber.org/zap"
)

type Manager struct {
	queue           *queue.PriorityQueue
	backoffSecs     []int
	maxRetries      int
	channelDisable  time.Duration

	deadLetterStore []*models.Task
	deadLetterMu    sync.RWMutex

	logger *zap.Logger
}

func NewManager(q *queue.PriorityQueue, backoffSecs []int, maxRetries int, channelDisable time.Duration, logger *zap.Logger) *Manager {
	return &Manager{
		queue:          q,
		backoffSecs:    backoffSecs,
		maxRetries:     maxRetries,
		channelDisable: channelDisable,
		deadLetterStore: make([]*models.Task, 0),
		logger:         logger,
	}
}

func (m *Manager) GetBackoff(attempt int) time.Duration {
	if attempt < 0 {
		attempt = 0
	}
	if attempt >= len(m.backoffSecs) {
		attempt = len(m.backoffSecs) - 1
	}
	return time.Duration(m.backoffSecs[attempt]) * time.Second
}

func (m *Manager) HandleFailure(task *models.Task, failureType models.FailureType, errorMsg string, channel *models.Channel) bool {
	now := time.Now()
	task.UpdatedAt = now
	task.FailureType = failureType
	task.FailureReason = errorMsg

	attempt := models.Attempt{
		AttemptNum:  task.AttemptCount() + 1,
		Status:      models.TaskStatusFailed,
		FailureType: failureType,
		ErrorMsg:    errorMsg,
		SentAt:      &now,
	}
	if channel != nil {
		attempt.ChannelID = channel.ID
		attempt.ChannelType = channel.Type
	}
	task.Attempts = append(task.Attempts, attempt)

	switch failureType {
	case models.FailureTypeContentError, models.FailureTypeUserNotFound:
		m.MoveToDeadLetter(task)
		return false
	case models.FailureTypeChannelUnavailable:
		if channel != nil {
			channel.DisableForDuration(m.channelDisable)
			m.logger.Warn("channel disabled temporarily",
				zap.String("channel_id", channel.ID),
				zap.Duration("duration", m.channelDisable),
			)
		}
	case models.FailureTypeRateLimited, models.FailureTypeOther:
	}

	if task.AttemptCount() >= m.maxRetries {
		m.MoveToDeadLetter(task)
		return false
	}

	backoff := m.GetBackoff(task.AttemptCount() - 1)
	nextRetry := now.Add(backoff)
	task.NextRetryAt = &nextRetry
	task.Status = models.TaskStatusPending

	go func() {
		time.Sleep(backoff)
		task.Status = models.TaskStatusPending
		if err := m.queue.Enqueue(task); err != nil {
			m.logger.Error("failed to re-enqueue task after backoff",
				zap.String("task_id", task.ID),
				zap.Error(err),
			)
		}
	}()

	return true
}

func (m *Manager) MoveToDeadLetter(task *models.Task) {
	task.Status = models.TaskStatusDead
	task.UpdatedAt = time.Now()

	m.deadLetterMu.Lock()
	m.deadLetterStore = append(m.deadLetterStore, task)
	m.deadLetterMu.Unlock()

	m.queue.EnqueueDeadLetter(task)

	m.logger.Warn("task moved to dead letter",
		zap.String("task_id", task.ID),
		zap.String("reason", task.FailureReason),
	)
}

func (m *Manager) GetDeadLetterList(offset, limit int) ([]*models.Task, int) {
	m.deadLetterMu.RLock()
	defer m.deadLetterMu.RUnlock()

	total := len(m.deadLetterStore)
	if offset >= total {
		return []*models.Task{}, total
	}

	end := offset + limit
	if end > total {
		end = total
	}

	result := make([]*models.Task, end-offset)
	copy(result, m.deadLetterStore[offset:end])
	return result, total
}

func (m *Manager) ReplayDeadLetter(taskID string) bool {
	m.deadLetterMu.Lock()
	defer m.deadLetterMu.Unlock()

	for i, task := range m.deadLetterStore {
		if task.ID == taskID {
			m.deadLetterStore = append(m.deadLetterStore[:i], m.deadLetterStore[i+1:]...)
			task.Attempts = []models.Attempt{}
			task.FailureReason = ""
			task.FailureType = ""
			task.NextRetryAt = nil
			task.Status = models.TaskStatusPending
			task.UpdatedAt = time.Now()
			if err := m.queue.Enqueue(task); err != nil {
				m.logger.Error("failed to replay dead letter task",
					zap.String("task_id", taskID),
					zap.Error(err),
				)
				return false
			}
			m.logger.Info("dead letter task replayed",
				zap.String("task_id", taskID),
			)
			return true
		}
	}
	return false
}

func (m *Manager) LoadDeadLetters(tasks []*models.Task) {
	m.deadLetterMu.Lock()
	defer m.deadLetterMu.Unlock()
	m.deadLetterStore = tasks
}

func (m *Manager) GetAllDeadLetters() []*models.Task {
	m.deadLetterMu.RLock()
	defer m.deadLetterMu.RUnlock()
	result := make([]*models.Task, len(m.deadLetterStore))
	copy(result, m.deadLetterStore)
	return result
}
