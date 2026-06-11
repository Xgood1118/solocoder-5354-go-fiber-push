package handlers

import (
	"net/http"
	"strconv"
	"time"

	"github.com/gofiber/fiber/v2"
	"github.com/google/uuid"

	"push-service/channels"
	"push-service/models"
	"push-service/retry"
	"push-service/services"
	"push-service/storage"
)

type AdminHandler struct {
	service    *services.PushService
	channelReg *channels.Registry
	store      *storage.Store
	retryMgr   *retry.Manager
}

func NewAdminHandler(service *services.PushService, reg *channels.Registry, store *storage.Store, retryMgr *retry.Manager) *AdminHandler {
	return &AdminHandler{
		service:    service,
		channelReg: reg,
		store:      store,
		retryMgr:   retryMgr,
	}
}

type CreateChannelRequest struct {
	Type          string                 `json:"type"`
	Name          string                 `json:"name"`
	Status        string                 `json:"status"`
	EmailConfig   *models.EmailConfig    `json:"email_config,omitempty"`
	SMSConfig     *models.SMSConfig      `json:"sms_config,omitempty"`
	WebhookConfig *models.WebhookConfig  `json:"webhook_config,omitempty"`
	IMConfig      *models.IMConfig       `json:"im_config,omitempty"`
	AppPushConfig *models.AppPushConfig  `json:"app_push_config,omitempty"`
}

func (h *AdminHandler) CreateChannel(c *fiber.Ctx) error {
	var req CreateChannelRequest
	if err := c.BodyParser(&req); err != nil {
		return c.Status(http.StatusBadRequest).JSON(fiber.Map{
			"error": "invalid request body: " + err.Error(),
		})
	}

	if req.Type == "" {
		return c.Status(http.StatusBadRequest).JSON(fiber.Map{
			"error": "type is required",
		})
	}
	if req.Name == "" {
		return c.Status(http.StatusBadRequest).JSON(fiber.Map{
			"error": "name is required",
		})
	}

	status := models.ChannelStatus(req.Status)
	if status == "" {
		status = models.ChannelStatusActive
	}

	channel := &models.Channel{
		ID:            uuid.New().String(),
		Type:          models.ChannelType(req.Type),
		Name:          req.Name,
		Status:        status,
		EmailConfig:   req.EmailConfig,
		SMSConfig:     req.SMSConfig,
		WebhookConfig: req.WebhookConfig,
		IMConfig:      req.IMConfig,
		AppPushConfig: req.AppPushConfig,
		CreatedAt:     time.Now(),
		UpdatedAt:     time.Now(),
	}

	h.channelReg.AddChannel(channel)

	channelsList := h.channelReg.ListChannels()
	if err := h.store.SaveChannels(channelsList); err != nil {
		return c.Status(http.StatusInternalServerError).JSON(fiber.Map{
			"error": "failed to save channels: " + err.Error(),
		})
	}

	return c.Status(http.StatusCreated).JSON(channel)
}

type UpdateChannelStatusRequest struct {
	Status string `json:"status"`
}

func (h *AdminHandler) UpdateChannelStatus(c *fiber.Ctx) error {
	id := c.Params("id")
	if id == "" {
		return c.Status(http.StatusBadRequest).JSON(fiber.Map{
			"error": "channel id is required",
		})
	}

	var req UpdateChannelStatusRequest
	if err := c.BodyParser(&req); err != nil {
		return c.Status(http.StatusBadRequest).JSON(fiber.Map{
			"error": "invalid request body: " + err.Error(),
		})
	}

	channel, ok := h.channelReg.GetChannel(id)
	if !ok {
		return c.Status(http.StatusNotFound).JSON(fiber.Map{
			"error": "channel not found",
		})
	}

	channel.Status = models.ChannelStatus(req.Status)
	channel.UpdatedAt = time.Now()
	channel.DisabledUntil = nil

	h.channelReg.UpdateChannel(channel)

	channelsList := h.channelReg.ListChannels()
	if err := h.store.SaveChannels(channelsList); err != nil {
		return c.Status(http.StatusInternalServerError).JSON(fiber.Map{
			"error": "failed to save channels: " + err.Error(),
		})
	}

	return c.JSON(channel)
}

func (h *AdminHandler) ListChannels(c *fiber.Ctx) error {
	channels := h.channelReg.ListChannels()
	return c.JSON(fiber.Map{
		"items": channels,
		"total": len(channels),
	})
}

type CreateTemplateRequest struct {
	Name             string                  `json:"name"`
	Type             string                  `json:"type"`
	ChannelIDs       []string                `json:"channel_ids"`
	DefaultChannelID string                  `json:"default_channel_id,omitempty"`
	Contents         []models.ChannelContent `json:"contents"`
	Variables        []models.VariableSchema `json:"variables"`
}

func (h *AdminHandler) CreateTemplate(c *fiber.Ctx) error {
	var req CreateTemplateRequest
	if err := c.BodyParser(&req); err != nil {
		return c.Status(http.StatusBadRequest).JSON(fiber.Map{
			"error": "invalid request body: " + err.Error(),
		})
	}

	if req.Name == "" {
		return c.Status(http.StatusBadRequest).JSON(fiber.Map{
			"error": "name is required",
		})
	}
	if len(req.ChannelIDs) == 0 {
		return c.Status(http.StatusBadRequest).JSON(fiber.Map{
			"error": "channel_ids is required",
		})
	}
	if len(req.Contents) == 0 {
		return c.Status(http.StatusBadRequest).JSON(fiber.Map{
			"error": "contents is required",
		})
	}

	tplType := models.TemplateType(req.Type)
	if tplType == "" {
		tplType = models.TemplateTypeTransactional
	}

	template := &models.Template{
		ID:               uuid.New().String(),
		Name:             req.Name,
		Type:             tplType,
		ChannelIDs:       req.ChannelIDs,
		DefaultChannelID: req.DefaultChannelID,
		Contents:         req.Contents,
		Variables:        req.Variables,
		CreatedAt:        time.Now(),
		UpdatedAt:        time.Now(),
	}

	h.store.AddTemplate(template)
	if err := h.store.SaveTemplates(); err != nil {
		return c.Status(http.StatusInternalServerError).JSON(fiber.Map{
			"error": "failed to save template: " + err.Error(),
		})
	}

	return c.Status(http.StatusCreated).JSON(template)
}

func (h *AdminHandler) ListTemplates(c *fiber.Ctx) error {
	templates := h.store.ListTemplates()
	return c.JSON(fiber.Map{
		"items": templates,
		"total": len(templates),
	})
}

func (h *AdminHandler) GetDeadLetters(c *fiber.Ctx) error {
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

	tasks, total := h.retryMgr.GetDeadLetterList(offset, limit)

	return c.JSON(fiber.Map{
		"items":  tasks,
		"total":  total,
		"offset": offset,
		"limit":  limit,
	})
}

func (h *AdminHandler) ReplayDeadLetter(c *fiber.Ctx) error {
	id := c.Params("id")
	if id == "" {
		return c.Status(http.StatusBadRequest).JSON(fiber.Map{
			"error": "task id is required",
		})
	}

	if ok := h.retryMgr.ReplayDeadLetter(id); !ok {
		return c.Status(http.StatusNotFound).JSON(fiber.Map{
			"error": "dead letter task not found",
		})
	}

	deadLetters := h.retryMgr.GetAllDeadLetters()
	if err := h.store.SaveDeadLetters(deadLetters); err != nil {
		return c.Status(http.StatusInternalServerError).JSON(fiber.Map{
			"error": "failed to save dead letters: " + err.Error(),
		})
	}

	return c.JSON(fiber.Map{
		"message": "task replayed successfully",
		"task_id": id,
	})
}

func (h *AdminHandler) GetStats(c *fiber.Ctx) error {
	stats := h.service.GetStats()
	return c.JSON(stats)
}

type CreateRecipientRequest struct {
	ExternalUserID string                      `json:"external_user_id"`
	Email          string                      `json:"email,omitempty"`
	Phone          string                      `json:"phone,omitempty"`
	DeviceTokens   []string                    `json:"device_tokens,omitempty"`
	IMAccounts     models.IMAccounts           `json:"im_accounts,omitempty"`
	Preferences    []models.ChannelPreference  `json:"preferences,omitempty"`
}

func (h *AdminHandler) CreateRecipient(c *fiber.Ctx) error {
	var req CreateRecipientRequest
	if err := c.BodyParser(&req); err != nil {
		return c.Status(http.StatusBadRequest).JSON(fiber.Map{
			"error": "invalid request body: " + err.Error(),
		})
	}

	if req.ExternalUserID == "" {
		return c.Status(http.StatusBadRequest).JSON(fiber.Map{
			"error": "external_user_id is required",
		})
	}

	recipient := &models.Recipient{
		ID:             uuid.New().String(),
		ExternalUserID: req.ExternalUserID,
		Email:          req.Email,
		Phone:          req.Phone,
		DeviceTokens:   req.DeviceTokens,
		IMAccounts:     req.IMAccounts,
		Preferences:    req.Preferences,
		CreatedAt:      time.Now(),
		UpdatedAt:      time.Now(),
	}

	h.store.AddRecipient(recipient)
	if err := h.store.SaveRecipients(); err != nil {
		return c.Status(http.StatusInternalServerError).JSON(fiber.Map{
			"error": "failed to save recipient: " + err.Error(),
		})
	}

	return c.Status(http.StatusCreated).JSON(recipient)
}

func (h *AdminHandler) ListRecipients(c *fiber.Ctx) error {
	recipients := h.store.ListRecipients()
	return c.JSON(fiber.Map{
		"items": recipients,
		"total": len(recipients),
	})
}
