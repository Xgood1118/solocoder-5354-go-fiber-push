package main

import (
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/gofiber/contrib/fiberzap"
	"github.com/gofiber/fiber/v2"
	"github.com/gofiber/fiber/v2/middleware/cors"
	"github.com/gofiber/fiber/v2/middleware/recover"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/valyala/fasthttp/fasthttpadaptor"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"

	"push-service/channels"
	"push-service/config"
	"push-service/handlers"
	"push-service/queue"
	"push-service/ratelimit"
	"push-service/retry"
	"push-service/services"
	"push-service/storage"
)

func main() {
	cfg, err := config.Load(".")
	if err != nil {
		log.Fatalf("load config failed: %v", err)
	}

	logger := initLogger(cfg.Log.Level, cfg.Log.Format)
	defer logger.Sync()

	logger.Info("push service starting...")

	store := storage.NewStore(
		cfg.Storage.DataDir,
		cfg.Storage.DeadletterFile,
		cfg.Storage.ChannelsFile,
		cfg.Storage.TemplatesFile,
		cfg.Storage.RecipientsFile,
		cfg.Storage.SyncIntervalSec,
		logger,
	)
	if err := store.Init(); err != nil {
		logger.Fatal("store init failed", zap.Error(err))
	}
	store.StartSync()
	defer store.Stop()

	q := queue.NewPriorityQueue(
		cfg.Queue.HighCapacity,
		cfg.Queue.NormalCapacity,
		cfg.Queue.LowCapacity,
		1000,
	)

	dedup := ratelimit.NewDedupCache(32, time.Duration(cfg.Rate.DedupWindowSec)*time.Second)
	hourlyCounter := ratelimit.NewHourlyCounter(32, cfg.Rate.HourlyLimit)

	channelReg := channels.NewRegistry()
	channelReg.RegisterSender(channels.NewEmailSender())
	channelReg.RegisterSender(channels.NewSMSSender())
	channelReg.RegisterSender(channels.NewWebhookSender())
	channelReg.RegisterSender(channels.NewIMSender())
	channelReg.RegisterSender(channels.NewAppPushSender())

	loadedChannels, err := store.LoadChannels()
	if err != nil {
		logger.Warn("load channels failed", zap.Error(err))
	}
	channelReg.LoadChannels(loadedChannels)
	logger.Info("loaded channels", zap.Int("count", len(loadedChannels)))

	deadLetters, err := store.LoadDeadLetters()
	if err != nil {
		logger.Warn("load dead letters failed", zap.Error(err))
	}

	retryMgr := retry.NewManager(
		q,
		cfg.Retry.BackoffSecs,
		cfg.Retry.MaxRetries,
		time.Duration(cfg.Retry.ChannelDisableSec)*time.Second,
		logger,
	)
	retryMgr.LoadDeadLetters(deadLetters)
	logger.Info("loaded dead letters", zap.Int("count", len(deadLetters)))

	pushService := services.NewPushService(
		q,
		channelReg,
		store,
		dedup,
		hourlyCounter,
		retryMgr,
		cfg.Worker.Count,
		logger,
	)
	pushService.Start()
	defer pushService.Stop()

	pushHandler := handlers.NewPushHandler(pushService, store)
	adminHandler := handlers.NewAdminHandler(pushService, channelReg, store, retryMgr)

	app := fiber.New(fiber.Config{
		AppName:      "Push Service",
		ReadTimeout:  30 * time.Second,
		WriteTimeout: 30 * time.Second,
		IdleTimeout:  120 * time.Second,
	})

	app.Use(recover.New())
	app.Use(cors.New())

	app.Use(fiberzap.New(fiberzap.Config{
		Logger: logger,
	}))

	httpRequestsTotal := prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "push_service_http_requests_total",
			Help: "Total number of HTTP requests",
		},
		[]string{"method", "path", "status"},
	)
	prometheus.MustRegister(httpRequestsTotal)

	promHandler := fasthttpadaptor.NewFastHTTPHandler(promhttp.Handler())
	app.Get("/metrics", func(c *fiber.Ctx) error {
		promHandler(c.Context())
		return nil
	})

	app.Use(func(c *fiber.Ctx) error {
		start := time.Now()
		err := c.Next()
		_ = time.Since(start)
		status := fmt.Sprintf("%d", c.Response().StatusCode())
		method := c.Method()
		pathTemplate := c.Route().Path
		if pathTemplate == "" {
			pathTemplate = c.Path()
		}
		httpRequestsTotal.WithLabelValues(method, pathTemplate, status).Inc()
		return err
	})

	app.Get("/health", func(c *fiber.Ctx) error {
		return c.JSON(fiber.Map{
			"status": "ok",
			"time":   time.Now().UTC().Format(time.RFC3339),
		})
	})

	api := app.Group("/api/v1")

	pushes := api.Group("/pushes")
	pushes.Post("", pushHandler.CreatePush)
	pushes.Post("/batch", pushHandler.BatchCreatePush)
	pushes.Get("/:id", pushHandler.GetPush)
	pushes.Get("", pushHandler.ListPushes)

	admin := api.Group("/admin")
	admin.Post("/channels", adminHandler.CreateChannel)
	admin.Patch("/channels/:id", adminHandler.UpdateChannelStatus)
	admin.Get("/channels", adminHandler.ListChannels)

	admin.Post("/templates", adminHandler.CreateTemplate)
	admin.Get("/templates", adminHandler.ListTemplates)

	admin.Post("/recipients", adminHandler.CreateRecipient)
	admin.Get("/recipients", adminHandler.ListRecipients)

	admin.Get("/deadletter", adminHandler.GetDeadLetters)
	admin.Post("/deadletter/:id/replay", adminHandler.ReplayDeadLetter)

	admin.Get("/stats", adminHandler.GetStats)

	addr := fmt.Sprintf("%s:%d", cfg.Server.Host, cfg.Server.Port)
	logger.Info("server listening", zap.String("addr", addr))

	go func() {
		if err := app.Listen(addr); err != nil {
			logger.Fatal("server error", zap.Error(err))
		}
	}()

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	logger.Info("shutdown signal received, shutting down...")

	if err := app.Shutdown(); err != nil {
		logger.Error("shutdown error", zap.Error(err))
	}

	logger.Info("server shutdown complete")
}

func initLogger(level, format string) *zap.Logger {
	var zapLevel zapcore.Level
	switch level {
	case "debug":
		zapLevel = zap.DebugLevel
	case "info":
		zapLevel = zap.InfoLevel
	case "warn":
		zapLevel = zap.WarnLevel
	case "error":
		zapLevel = zap.ErrorLevel
	default:
		zapLevel = zap.InfoLevel
	}

	config := zap.Config{
		Level:       zap.NewAtomicLevelAt(zapLevel),
		Development: false,
		Sampling: &zap.SamplingConfig{
			Initial:    100,
			Thereafter: 100,
		},
		Encoding:         format,
		EncoderConfig:    zap.NewProductionEncoderConfig(),
		OutputPaths:      []string{"stdout"},
		ErrorOutputPaths: []string{"stderr"},
	}

	if format == "console" {
		config.EncoderConfig = zap.NewDevelopmentEncoderConfig()
	}

	logger, err := config.Build()
	if err != nil {
		log.Fatalf("init logger failed: %v", err)
	}
	return logger
}
