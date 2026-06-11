package storage

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"

	"push-service/models"
	"go.uber.org/zap"
)

type Store struct {
	dataDir          string
	deadletterFile   string
	channelsFile     string
	templatesFile    string
	recipientsFile   string
	syncInterval     time.Duration

	templates map[string]*models.Template
	recipients map[string]*models.Recipient
	tasks     map[string]*models.Task

	mu       sync.RWMutex
	logger   *zap.Logger
	stopChan chan struct{}
}

func NewStore(dataDir, deadletterFile, channelsFile, templatesFile, recipientsFile string, syncIntervalSec int, logger *zap.Logger) *Store {
	return &Store{
		dataDir:        dataDir,
		deadletterFile: deadletterFile,
		channelsFile:   channelsFile,
		templatesFile:  templatesFile,
		recipientsFile: recipientsFile,
		syncInterval:   time.Duration(syncIntervalSec) * time.Second,
		templates:      make(map[string]*models.Template),
		recipients:     make(map[string]*models.Recipient),
		tasks:          make(map[string]*models.Task),
		logger:         logger,
		stopChan:       make(chan struct{}),
	}
}

func (s *Store) Init() error {
	if err := os.MkdirAll(s.dataDir, 0755); err != nil {
		return fmt.Errorf("create data dir error: %w", err)
	}
	if err := s.LoadTemplates(); err != nil {
		s.logger.Warn("load templates failed", zap.Error(err))
	}
	if err := s.LoadRecipients(); err != nil {
		s.logger.Warn("load recipients failed", zap.Error(err))
	}
	return nil
}

func (s *Store) StartSync() {
	ticker := time.NewTicker(s.syncInterval)
	go func() {
		for {
			select {
			case <-ticker.C:
				s.SyncAll()
			case <-s.stopChan:
				ticker.Stop()
				return
			}
		}
	}()
}

func (s *Store) Stop() {
	close(s.stopChan)
	s.SyncAll()
}

func (s *Store) SyncAll() {
	s.SaveTemplates()
	s.SaveRecipients()
	s.SaveTasks()
}

func (s *Store) filePath(filename string) string {
	return filepath.Join(s.dataDir, filename)
}

func (s *Store) LoadDeadLetters() ([]*models.Task, error) {
	path := s.filePath(s.deadletterFile)
	data, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return []*models.Task{}, nil
		}
		return nil, err
	}
	var tasks []*models.Task
	if err := json.Unmarshal(data, &tasks); err != nil {
		return nil, fmt.Errorf("unmarshal deadletters error: %w", err)
	}
	return tasks, nil
}

func (s *Store) SaveDeadLetters(tasks []*models.Task) error {
	path := s.filePath(s.deadletterFile)
	data, err := json.MarshalIndent(tasks, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal deadletters error: %w", err)
	}
	return os.WriteFile(path, data, 0644)
}

func (s *Store) LoadChannels() ([]*models.Channel, error) {
	path := s.filePath(s.channelsFile)
	data, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return []*models.Channel{}, nil
		}
		return nil, err
	}
	var channels []*models.Channel
	if err := json.Unmarshal(data, &channels); err != nil {
		return nil, fmt.Errorf("unmarshal channels error: %w", err)
	}
	return channels, nil
}

func (s *Store) SaveChannels(channels []*models.Channel) error {
	path := s.filePath(s.channelsFile)
	data, err := json.MarshalIndent(channels, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal channels error: %w", err)
	}
	return os.WriteFile(path, data, 0644)
}

func (s *Store) LoadTemplates() error {
	path := s.filePath(s.templatesFile)
	data, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	var templates []*models.Template
	if err := json.Unmarshal(data, &templates); err != nil {
		return fmt.Errorf("unmarshal templates error: %w", err)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, t := range templates {
		s.templates[t.ID] = t
	}
	return nil
}

func (s *Store) SaveTemplates() error {
	s.mu.RLock()
	templates := make([]*models.Template, 0, len(s.templates))
	for _, t := range s.templates {
		templates = append(templates, t)
	}
	s.mu.RUnlock()

	path := s.filePath(s.templatesFile)
	data, err := json.MarshalIndent(templates, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal templates error: %w", err)
	}
	return os.WriteFile(path, data, 0644)
}

func (s *Store) GetTemplate(id string) (*models.Template, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	t, ok := s.templates[id]
	return t, ok
}

func (s *Store) AddTemplate(template *models.Template) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.templates[template.ID] = template
}

func (s *Store) ListTemplates() []*models.Template {
	s.mu.RLock()
	defer s.mu.RUnlock()
	result := make([]*models.Template, 0, len(s.templates))
	for _, t := range s.templates {
		result = append(result, t)
	}
	return result
}

func (s *Store) LoadRecipients() error {
	path := s.filePath(s.recipientsFile)
	data, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	var recipients []*models.Recipient
	if err := json.Unmarshal(data, &recipients); err != nil {
		return fmt.Errorf("unmarshal recipients error: %w", err)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, r := range recipients {
		s.recipients[r.ID] = r
	}
	return nil
}

func (s *Store) SaveRecipients() error {
	s.mu.RLock()
	recipients := make([]*models.Recipient, 0, len(s.recipients))
	for _, r := range s.recipients {
		recipients = append(recipients, r)
	}
	s.mu.RUnlock()

	path := s.filePath(s.recipientsFile)
	data, err := json.MarshalIndent(recipients, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal recipients error: %w", err)
	}
	return os.WriteFile(path, data, 0644)
}

func (s *Store) GetRecipient(id string) (*models.Recipient, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	r, ok := s.recipients[id]
	return r, ok
}

func (s *Store) AddRecipient(recipient *models.Recipient) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.recipients[recipient.ID] = recipient
}

func (s *Store) ListRecipients() []*models.Recipient {
	s.mu.RLock()
	defer s.mu.RUnlock()
	result := make([]*models.Recipient, 0, len(s.recipients))
	for _, r := range s.recipients {
		result = append(result, r)
	}
	return result
}

func (s *Store) AddTask(task *models.Task) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.tasks[task.ID] = task
}

func (s *Store) UpdateTask(task *models.Task) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.tasks[task.ID] = task
}

func (s *Store) GetTask(id string) (*models.Task, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	t, ok := s.tasks[id]
	return t, ok
}

func (s *Store) ListTasks(status models.TaskStatus, offset, limit int) ([]*models.Task, int) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	var filtered []*models.Task
	for _, t := range s.tasks {
		if status == "" || t.Status == status {
			filtered = append(filtered, t)
		}
	}

	total := len(filtered)
	if offset >= total {
		return []*models.Task{}, total
	}
	end := offset + limit
	if end > total {
		end = total
	}
	return filtered[offset:end], total
}

func (s *Store) SaveTasks() error {
	s.mu.RLock()
	tasks := make([]*models.Task, 0, len(s.tasks))
	for _, t := range s.tasks {
		tasks = append(tasks, t)
	}
	s.mu.RUnlock()

	path := filepath.Join(s.dataDir, "tasks.json")
	data, err := json.MarshalIndent(tasks, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal tasks error: %w", err)
	}
	return os.WriteFile(path, data, 0644)
}
