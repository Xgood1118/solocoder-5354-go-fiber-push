package handlers

import (
	"net/http"
	"strconv"
	"time"

	"github.com/gofiber/fiber/v2"
	"github.com/google/uuid"

	"push-service/models"
	"push-service/queue"
	"push-service/services"
	"push-service/storage"
)

type PushHandler struct {
	service *services.PushService
	store   *storage.Store
}

func NewPushHandler(service *services.PushService, store *storage.Store) *PushHandler {
	return &PushHandler{
		service: service,
		store:   store,
	}
}

type CreatePushRequest struct {
	TemplateID       string                 `json:"template_id"`
	RecipientIDs     []string               `json:"recipient_ids"`
	Variables        map[string]interface{} `json:"variables"`
	ChannelOverrides []string               `json:"channel_overrides,omitempty"`
	Priority         string                 `json:"priority"`
}

type CreatePushResponse struct {
	TaskID string `json:"task_id"`
	Status string `json:"status"`
}

func (h *PushHandler) CreatePush(c *fiber.Ctx) error {
	var req CreatePushRequest
	if err := c.BodyParser(&req); err != nil {
		return c.Status(http.StatusBadRequest).JSON(fiber.Map{
			"error": "invalid request body: " + err.Error(),
		})
	}

	if req.TemplateID == "" {
		return c.Status(http.StatusBadRequest).JSON(fiber.Map{
			"error": "template_id is required",
		})
	}
	if len(req.RecipientIDs) == 0 {
		return c.Status(http.StatusBadRequest).JSON(fiber.Map{
			"error": "recipient_ids is required",
		})
	}

	priority := models.TaskPriority(req.Priority)
	if priority == "" {
		priority = models.PriorityNormal
	}
	if priority != models.PriorityHigh && priority != models.PriorityNormal && priority != models.PriorityLow {
		return c.Status(http.StatusBadRequest).JSON(fiber.Map{
			"error": "invalid priority, must be high/normal/low",
		})
	}

	if err := h.service.ValidateTemplateVariables(req.TemplateID, req.Variables); err != nil {
		return c.Status(http.StatusUnprocessableEntity).JSON(fiber.Map{
			"error": err.Error(),
		})
	}

	task := &models.Task{
		ID:               uuid.New().String(),
		TemplateID:       req.TemplateID,
		RecipientIDs:     req.RecipientIDs,
		Variables:        req.Variables,
		ChannelOverrides: req.ChannelOverrides,
		Priority:         priority,
		Status:           models.TaskStatusPending,
		EnqueuedAt:       time.Now(),
		UpdatedAt:        time.Now(),
	}

	if err := h.service.SubmitTask(task); err != nil {
		if err == queue.ErrQueueFull {
			return c.Status(http.StatusTooManyRequests).JSON(fiber.Map{
				"error": "queue is full, please retry later",
			})
		}
		return c.Status(http.StatusInternalServerError).JSON(fiber.Map{
			"error": err.Error(),
		})
	}

	return c.Status(http.StatusAccepted).JSON(CreatePushResponse{
		TaskID: task.ID,
		Status: string(task.Status),
	})
}

type BatchCreatePushRequest struct {
	Tasks []CreatePushRequest `json:"tasks"`
}

type BatchCreatePushResponse struct {
	TaskIDs []string      `json:"task_ids"`
	Failed  []BatchFailed `json:"failed"`
}

type BatchFailed struct {
	Index  int    `json:"index"`
	Reason string `json:"reason"`
}

func (h *PushHandler) BatchCreatePush(c *fiber.Ctx) error {
	var req BatchCreatePushRequest
	if err := c.BodyParser(&req); err != nil {
		return c.Status(http.StatusBadRequest).JSON(fiber.Map{
			"error": "invalid request body: " + err.Error(),
		})
	}

	if len(req.Tasks) == 0 {
		return c.Status(http.StatusBadRequest).JSON(fiber.Map{
			"error": "tasks is required",
		})
	}
	if len(req.Tasks) > 100 {
		return c.Status(http.StatusBadRequest).JSON(fiber.Map{
			"error": "batch size exceeds 100",
		})
	}

	taskIDs := make([]string, 0, len(req.Tasks))
	failed := make([]BatchFailed, 0)

	for i, t := range req.Tasks {
		if t.TemplateID == "" || len(t.RecipientIDs) == 0 {
			failed = append(failed, BatchFailed{Index: i, Reason: "missing required fields"})
			continue
		}

		priority := models.TaskPriority(t.Priority)
		if priority == "" {
			priority = models.PriorityNormal
		}

		if err := h.service.ValidateTemplateVariables(t.TemplateID, t.Variables); err != nil {
			failed = append(failed, BatchFailed{Index: i, Reason: err.Error()})
			continue
		}

		task := &models.Task{
			ID:               uuid.New().String(),
			TemplateID:       t.TemplateID,
			RecipientIDs:     t.RecipientIDs,
			Variables:        t.Variables,
			ChannelOverrides: t.ChannelOverrides,
			Priority:         priority,
			Status:           models.TaskStatusPending,
			EnqueuedAt:       time.Now(),
			UpdatedAt:        time.Now(),
		}

		if err := h.service.SubmitTask(task); err != nil {
			failed = append(failed, BatchFailed{Index: i, Reason: err.Error()})
			continue
		}

		taskIDs = append(taskIDs, task.ID)
	}

	return c.Status(http.StatusAccepted).JSON(BatchCreatePushResponse{
		TaskIDs: taskIDs,
		Failed:  failed,
	})
}

func (h *PushHandler) GetPush(c *fiber.Ctx) error {
	id := c.Params("id")
	if id == "" {
		return c.Status(http.StatusBadRequest).JSON(fiber.Map{
			"error": "task id is required",
		})
	}

	task, ok := h.service.GetTask(id)
	if !ok {
		return c.Status(http.StatusNotFound).JSON(fiber.Map{
			"error": "task not found",
		})
	}

	return c.JSON(task)
}

func (h *PushHandler) ListPushes(c *fiber.Ctx) error {
	status := models.TaskStatus(c.Query("status"))

	offsetStr := c.Query("offset", "0")
	limitStr := c.Query("limit", "50")

	offset, err := strconv.Atoi(offsetStr)
	if err != nil || offset < 0 {
		offset = 0
	}

	limit, err := strconv.Atoi(limitStr)
	if err != nil || limit <= 0 || limit > 500 {
		limit = 50
	}

	tasks, total := h.service.ListTasks(status, offset, limit)

	return c.JSON(fiber.Map{
		"items": tasks,
		"total": total,
		"offset": offset,
		"limit":  limit,
	})
}
