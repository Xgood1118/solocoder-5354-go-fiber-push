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

			recipientResults := s.sendToRecipient(tpl, task, rid)
			mu.Lock()
			results = append(results, recipientResults...)
			mu.Unlock()
		}(recipientID)
	}

	wg.Wait()
	task.RecipientResults = results

	sentCount := 0
	failedCount := 0
	deadCount := 0
	for _, r := range results {
		switch r.Status {
		case models.TaskStatusSent:
			sentCount++
		case models.TaskStatusFailed:
			failedCount++
		case models.TaskStatusDead:
			deadCount++
		}
	}

	if len(results) == 0 {
		task.Status = models.TaskStatusFailed
		task.FailureReason = "no recipient results generated"
		s.stats.TotalFailed.Add(1)
		s.dispatchAfterFailure(task, models.FailureTypeOther, "no recipient results generated")
	} else if sentCount > 0 && failedCount == 0 && deadCount == 0 {
		task.Status = models.TaskStatusSent
		now := time.Now()
		task.SentAt = &now
		task.FailureReason = ""
		task.FailureType = ""
		s.stats.TotalSent.Add(int64(sentCount))
	} else if sentCount == 0 && deadCount > 0 && failedCount == 0 {
		task.Status = models.TaskStatusDead
		s.stats.TotalDead.Add(int64(deadCount))
		s.retryMgr.MoveToDeadLetter(task)
	} else {
		task.Status = models.TaskStatusFailed
		if failedCount > 0 {
			s.stats.TotalFailed.Add(int64(failedCount))
		}
		s.stats.TotalDead.Add(int64(deadCount))
		task.FailureReason = fmt.Sprintf("sent=%d failed=%d dead=%d", sentCount, failedCount, deadCount)
		s.dispatchAfterFailure(task, models.FailureTypeOther, task.FailureReason)
	}

	task.UpdatedAt = time.Now()
	s.store.UpdateTask(task)
}

func (s *PushService) dispatchAfterFailure(task *models.Task, failureType models.FailureType, reason string) {
	if task.AttemptCount() >= task.MaxRetries {
		s.retryMgr.MoveToDeadLetter(task)
		return
	}

	s.retryMgr.HandleFailure(task, failureType, reason, nil)
}

func (s *PushService) sendToRecipient(tpl *models.Template, task *models.Task, recipientID string) []models.RecipientResult {
	results := make([]models.RecipientResult, 0)

	recipient, ok := s.store.GetRecipient(recipientID)
	if !ok {
		results = append(results, models.RecipientResult{
			RecipientID: recipientID,
			Status:      models.TaskStatusDead,
			FailureType: models.FailureTypeUserNotFound,
			ErrorMsg:    "recipient not found",
		})
		return results
	}

	templateChannels := s.channelReg.GetChannelsByIDs(tpl.ChannelIDs)
	availableChannels := make([]*models.Channel, 0, len(templateChannels))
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
		results = append(results, models.RecipientResult{
			RecipientID: recipientID,
			Status:      models.TaskStatusDead,
			FailureType: models.FailureTypeChannelUnavailable,
			ErrorMsg:    "no available channels",
		})
		return results
	}

	preferredChannelIDs := recipient.GetPreferredChannels(channelIDs(availableChannels))
	preferredChannels := s.channelReg.GetChannelsByIDs(preferredChannelIDs)
	if len(preferredChannels) == 0 {
		preferredChannels = availableChannels
	}

	finalChannels := preferredChannels
	if len(task.ChannelOverrides) > 0 {
		finalChannels = availableChannels
	}

	channelResults := make(map[string]models.RecipientResult)
	anySuccess := false

	for _, ch := range finalChannels {
		if !ch.IsAvailable() {
			continue
		}

		r := models.RecipientResult{
			RecipientID: recipientID,
			Status:      models.TaskStatusFailed,
			ChannelID:   ch.ID,
			ChannelType: ch.Type,
		}

		channelContent := tpl.GetContentForChannel(ch.ID)
		if channelContent == nil {
			r.Status = models.TaskStatusDead
			r.FailureType = models.FailureTypeContentError
			r.ErrorMsg = "no content template for channel: " + ch.ID
			channelResults[ch.ID] = r
			continue
		}

		renderedContent, err := renderTemplate(channelContent.Content, task.Variables)
		if err != nil {
			r.Status = models.TaskStatusDead
			r.FailureType = models.FailureTypeContentError
			r.ErrorMsg = "template render error: " + err.Error()
			channelResults[ch.ID] = r
			continue
		}

		renderedSubject := channelContent.Subject
		if renderedSubject != "" {
			if subj, err := renderTemplate(channelContent.Subject, task.Variables); err == nil {
				renderedSubject = subj
			}
		}

		allowed, err := s.dedup.CheckAndSet(recipient.ID, tpl.ID, renderedContent)
		if err != nil {
			s.logger.Warn("dedup check error", zap.Error(err))
		}
		if !allowed {
			s.stats.TotalDedupHit.Add(1)
			r.Status = models.TaskStatusSent
			r.ErrorMsg = "dedup skipped"
			anySuccess = true
			channelResults[ch.ID] = r
			continue
		}

		if !s.hourlyLimit.CheckAndIncrement(recipient.ID) {
			s.stats.TotalRateHit.Add(1)
			r.FailureType = models.FailureTypeRateLimited
			r.ErrorMsg = "hourly rate limit exceeded"
			channelResults[ch.ID] = r
			continue
		}

		sendResult := s.channelReg.Send(ch.ID, recipient, renderedSubject, renderedContent)
		if sendResult.Success {
			r.Status = models.TaskStatusSent
			now := time.Now()
			ch.LastSentAt = &now
			ch.TotalSent++
			anySuccess = true
		} else {
			ch.TotalFailed++
			r.FailureType = sendResult.FailureType
			if sendResult.Err != nil {
				r.ErrorMsg = sendResult.Err.Error()
			}
			if sendResult.FailureType == models.FailureTypeContentError {
				r.Status = models.TaskStatusDead
			}
		}
		s.channelReg.UpdateChannel(ch)
		channelResults[ch.ID] = r
	}

	for _, r := range channelResults {
		results = append(results, r)
	}

	if anySuccess && len(results) == 0 {
		results = append(results, models.RecipientResult{
			RecipientID: recipientID,
			Status:      models.TaskStatusSent,
		})
	}

	return results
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
