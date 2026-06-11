package services

import (
	"bytes"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"text/template"
	"time"

	"push-service/channels"
	"push-service/models"
	"push-service/queue"
	"push-service/ratelimit"
	"push-service/retry"
	"push-service/storage"
	"go.uber.org/zap"
)

type PushService struct {
	queue       *queue.PriorityQueue
	channelReg  *channels.Registry
	store       *storage.Store
	dedup       *ratelimit.DedupCache
	hourlyLimit *ratelimit.HourlyCounter
	retryMgr    *retry.Manager

	workerCount int
	workers     []*worker

	stats       *Stats
	logger      *zap.Logger
	stopChan    chan struct{}
	running     atomic.Bool
}

type worker struct {
	id     int
	service *PushService
	active atomic.Bool
}

type Stats struct {
	TotalSent     atomic.Int64
	TotalFailed   atomic.Int64
	TotalDead     atomic.Int64
	TotalDedupHit atomic.Int64
	TotalRateHit  atomic.Int64
}

func NewPushService(
	q *queue.PriorityQueue,
	reg *channels.Registry,
	store *storage.Store,
	dedup *ratelimit.DedupCache,
	hourlyLimit *ratelimit.HourlyCounter,
	retryMgr *retry.Manager,
	workerCount int,
	logger *zap.Logger,
) *PushService {
	return &PushService{
		queue:       q,
		channelReg:  reg,
		store:       store,
		dedup:       dedup,
		hourlyLimit: hourlyLimit,
		retryMgr:    retryMgr,
		workerCount: workerCount,
		workers:     make([]*worker, workerCount),
		stats:       &Stats{},
		logger:      logger,
		stopChan:    make(chan struct{}),
	}
}

func (s *PushService) Start() {
	if s.running.Load() {
		return
	}
	s.running.Store(true)

	for i := 0; i < s.workerCount; i++ {
		w := &worker{id: i, service: s}
		s.workers[i] = w
		go w.run()
	}

	s.logger.Info("push service started", zap.Int("workers", s.workerCount))
}

func (s *PushService) Stop() {
	if !s.running.Load() {
		return
	}
	s.running.Store(false)
	close(s.stopChan)
	s.logger.Info("push service stopped")
}

func (s *PushService) SubmitTask(task *models.Task) error {
	if task.MaxRetries == 0 {
		task.MaxRetries = 5
	}
	task.EnqueuedAt = time.Now()
	task.UpdatedAt = time.Now()
	task.Status = models.TaskStatusPending

	s.store.AddTask(task)

	if err := s.queue.Enqueue(task); err != nil {
		task.Status = models.TaskStatusFailed
		task.FailureReason = err.Error()
		s.store.UpdateTask(task)
		return err
	}
	return nil
}

func (s *PushService) GetTask(id string) (*models.Task, bool) {
	return s.store.GetTask(id)
}

func (s *PushService) ListTasks(status models.TaskStatus, offset, limit int) ([]*models.Task, int) {
	return s.store.ListTasks(status, offset, limit)
}

func (s *PushService) GetStats() map[string]interface{} {
	high, normal, low, dead := s.queue.Len()
	totalSent := s.stats.TotalSent.Load()
	totalFailed := s.stats.TotalFailed.Load()
	successRate := float64(0)
	if totalSent+totalFailed > 0 {
		successRate = float64(totalSent) / float64(totalSent+totalFailed) * 100
	}

	channelStats := make(map[string]interface{})
	for _, ch := range s.channelReg.ListChannels() {
		channelStats[ch.ID] = map[string]interface{}{
			"name":         ch.Name,
			"type":         ch.Type,
			"status":       ch.Status,
			"total_sent":   ch.TotalSent,
			"total_failed": ch.TotalFailed,
			"available":    ch.IsAvailable(),
		}
	}

	return map[string]interface{}{
		"queue": map[string]interface{}{
			"high":   high,
			"normal": normal,
			"low":    low,
			"dead":   dead,
		},
		"total_sent":     totalSent,
		"total_failed":   totalFailed,
		"total_dead":     s.stats.TotalDead.Load(),
		"total_dedup":    s.stats.TotalDedupHit.Load(),
		"total_rate_hit": s.stats.TotalRateHit.Load(),
		"success_rate":   fmt.Sprintf("%.2f%%", successRate),
		"workers":        s.workerCount,
		"channels":       channelStats,
	}
}

func (w *worker) run() {
	w.active.Store(true)
	defer w.active.Store(false)

	s := w.service

	for {
		select {
		case <-s.stopChan:
			return
		default:
		}

		task, ok := s.queue.Dequeue()
		if !ok {
			time.Sleep(100 * time.Millisecond)
			continue
		}

		s.logger.Debug("worker processing task",
			zap.Int("worker_id", w.id),
			zap.String("task_id", task.ID),
		)

		s.processTask(task)
	}
}

func (s *PushService) processTask(task *models.Task) {
	defer func() {
		if r := recover(); r != nil {
			s.logger.Error("panic in processTask",
				zap.String("task_id", task.ID),
				zap.Any("panic", r),
			)
			task.Status = models.TaskStatusFailed
			task.FailureReason = fmt.Sprintf("panic: %v", r)
			s.store.UpdateTask(task)
		}
	}()

	tpl, ok := s.store.GetTemplate(task.TemplateID)
	if !ok {
		s.retryMgr.HandleFailure(task, models.FailureTypeContentError, "template not found: "+task.TemplateID, nil)
		s.stats.TotalDead.Add(1)
		s.store.UpdateTask(task)
		return
	}

	if err := validateVariables(tpl, task.Variables); err != nil {
		s.retryMgr.HandleFailure(task, models.FailureTypeContentError, err.Error(), nil)
		s.stats.TotalDead.Add(1)
		s.store.UpdateTask(task)
		return
	}

	results := make([]models.RecipientResult, 0, len(task.RecipientIDs))
	var wg sync.WaitGroup
	var mu sync.Mutex

	for _, recipientID := range task.RecipientIDs {
		wg.Add(1)
		go func(rid string) {
			defer wg.Done()

			result := s.sendToRecipient(tpl, task, rid)
			mu.Lock()
			results = append(results, result)
			mu.Unlock()
		}(recipientID)
	}

	wg.Wait()
	task.RecipientResults = results

	successCount := 0
	failedCount := 0
	deadCount := 0
	for _, r := range results {
		switch r.Status {
		case models.TaskStatusSent:
			successCount++
		case models.TaskStatusFailed:
			failedCount++
		case models.TaskStatusDead:
			deadCount++
		}
	}

	if failedCount == 0 && deadCount == 0 {
		task.Status = models.TaskStatusSent
		now := time.Now()
		task.SentAt = &now
		s.stats.TotalSent.Add(int64(successCount))
	} else if successCount == 0 && deadCount > 0 && failedCount == 0 {
		task.Status = models.TaskStatusDead
		s.stats.TotalDead.Add(int64(deadCount))
		s.retryMgr.MoveToDeadLetter(task)
	} else {
		task.Status = models.TaskStatusFailed
		s.stats.TotalFailed.Add(int64(failedCount))
		if task.ShouldRetry() {
			s.retryMgr.HandleFailure(task, models.FailureTypeOther, "partial failure", nil)
		} else {
			s.retryMgr.MoveToDeadLetter(task)
		}
	}

	task.UpdatedAt = time.Now()
	s.store.UpdateTask(task)
}

func (s *PushService) sendToRecipient(tpl *models.Template, task *models.Task, recipientID string) models.RecipientResult {
	result := models.RecipientResult{
		RecipientID: recipientID,
		Status:      models.TaskStatusFailed,
	}

	recipient, ok := s.store.GetRecipient(recipientID)
	if !ok {
		result.Status = models.TaskStatusDead
		result.FailureType = models.FailureTypeUserNotFound
		result.ErrorMsg = "recipient not found"
		return result
	}

	templateChannels := s.channelReg.GetChannelsByIDs(tpl.ChannelIDs)
	availableChannels := make([]*models.Channel, 0)
	for _, ch := range templateChannels {
		if ch.IsAvailable() {
			availableChannels = append(availableChannels, ch)
		}
	}

	if len(task.ChannelOverrides) > 0 {
		overrideChannels := s.channelReg.GetChannelsByIDs(task.ChannelOverrides)
		availableChannels = overrideChannels
	}

	if len(availableChannels) == 0 {
		result.Status = models.TaskStatusDead
		result.FailureType = models.FailureTypeChannelUnavailable
		result.ErrorMsg = "no available channels"
		return result
	}

	preferredChannelIDs := recipient.GetPreferredChannels(channelIDs(availableChannels))
	preferredChannels := s.channelReg.GetChannelsByIDs(preferredChannelIDs)
	if len(preferredChannels) == 0 {
		preferredChannels = availableChannels
	}

	for _, ch := range preferredChannels {
		if !ch.IsAvailable() {
			continue
		}

		channelContent := tpl.GetContentForChannel(ch.ID)
		if channelContent == nil {
			continue
		}

		renderedContent, err := renderTemplate(channelContent.Content, task.Variables)
		if err != nil {
			result.Status = models.TaskStatusDead
			result.FailureType = models.FailureTypeContentError
			result.ErrorMsg = "template render error: " + err.Error()
			return result
		}

		renderedSubject := channelContent.Subject
		if renderedSubject != "" {
			if s, err := renderTemplate(channelContent.Subject, task.Variables); err == nil {
				renderedSubject = s
			}
		}

		allowed, err := s.dedup.CheckAndSet(recipient.ID, tpl.ID, renderedContent)
		if err != nil {
			s.logger.Warn("dedup check error", zap.Error(err))
		}
		if !allowed {
			s.stats.TotalDedupHit.Add(1)
			result.Status = models.TaskStatusSent
			result.ChannelID = ch.ID
			result.ChannelType = ch.Type
			result.ErrorMsg = "dedup skipped"
			return result
		}

		if !s.hourlyLimit.CheckAndIncrement(recipient.ID) {
			s.stats.TotalRateHit.Add(1)
			result.FailureType = models.FailureTypeRateLimited
			result.ErrorMsg = "hourly rate limit exceeded"
			continue
		}

		sendResult := s.channelReg.Send(ch.ID, recipient, renderedSubject, renderedContent)
		if sendResult.Success {
			result.Status = models.TaskStatusSent
			result.ChannelID = ch.ID
			result.ChannelType = ch.Type
			now := time.Now()
			ch.LastSentAt = &now
			ch.TotalSent++
			s.channelReg.UpdateChannel(ch)
			return result
		}

		ch.TotalFailed++
		s.channelReg.UpdateChannel(ch)

		result.FailureType = sendResult.FailureType
		result.ErrorMsg = sendResult.Err.Error()
		result.ChannelID = ch.ID
		result.ChannelType = ch.Type

		if sendResult.FailureType == models.FailureTypeContentError {
			result.Status = models.TaskStatusDead
			return result
		}
		if sendResult.FailureType == models.FailureTypeChannelUnavailable {
			continue
		}
	}

	return result
}

func channelIDs(channels []*models.Channel) []string {
	ids := make([]string, len(channels))
	for i, ch := range channels {
		ids[i] = ch.ID
	}
	return ids
}

func renderTemplate(tplStr string, variables map[string]interface{}) (string, error) {
	tpl, err := template.New("content").Parse(tplStr)
	if err != nil {
		return "", fmt.Errorf("parse template error: %w", err)
	}

	var buf bytes.Buffer
	if err := tpl.Execute(&buf, variables); err != nil {
		return "", fmt.Errorf("execute template error: %w", err)
	}

	return buf.String(), nil
}

func validateVariables(tpl *models.Template, variables map[string]interface{}) error {
	for _, v := range tpl.Variables {
		val, exists := variables[v.Name]

		if !exists {
			if v.Required {
				return fmt.Errorf("missing required variable: %s", v.Name)
			}
			if v.Default != "" {
				variables[v.Name] = v.Default
			}
			continue
		}

		switch v.Type {
		case "string":
			if _, ok := val.(string); !ok {
				return fmt.Errorf("variable %s must be string", v.Name)
			}
		case "number":
			switch val.(type) {
			case int, int64, float64, float32:
			default:
				return fmt.Errorf("variable %s must be number", v.Name)
			}
		case "boolean":
			if _, ok := val.(bool); !ok {
				return fmt.Errorf("variable %s must be boolean", v.Name)
			}
		}
	}
	return nil
}

func (s *PushService) ValidateTemplateVariables(templateID string, variables map[string]interface{}) error {
	tpl, ok := s.store.GetTemplate(templateID)
	if !ok {
		return errors.New("template not found: " + templateID)
	}
	return validateVariables(tpl, variables)
}
