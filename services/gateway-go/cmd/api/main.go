package main

import (
	"context"
	"errors"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/ashwinlukose/pulseguard/gateway-go/internal/config"
	"github.com/ashwinlukose/pulseguard/gateway-go/internal/kafka"
	"github.com/ashwinlukose/pulseguard/gateway-go/internal/metrics"
	"github.com/ashwinlukose/pulseguard/gateway-go/internal/middleware"
	"github.com/ashwinlukose/pulseguard/gateway-go/internal/models"
	"github.com/ashwinlukose/pulseguard/gateway-go/internal/store"
	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

func main() {
	cfg := config.Load()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	pgStore, err := store.NewPostgresStore(ctx, cfg.DatabaseURL)
	if err != nil {
		log.Fatalf("Failed to connect to Postgres: %v", err)
	}
	defer pgStore.Close()

	producer, err := kafka.NewProducer(cfg.KafkaBrokers, cfg.RawTopic)
	if err != nil {
		log.Fatalf("Failed to connect to Kafka/Redpanda: %v", err)
	}
	defer producer.Close()

	rateLimiter := middleware.NewServiceRateLimiter(cfg.RateLimitRPS, cfg.RateLimitBurst)

	router := gin.New()
	router.Use(gin.Recovery())

	// Infrastructure endpoints
	router.GET("/healthz", func(c *gin.Context) {
		c.JSON(http.StatusOK, gin.H{"status": "ok", "service": "pulseguard-gateway-go"})
	})
	router.GET("/metrics", gin.WrapH(promhttp.Handler()))

	v1 := router.Group("/api/v1")
	{
		// High-throughput telemetry ingestion endpoint (rate-limited)
		v1.POST("/telemetry", rateLimiter.Middleware(), func(c *gin.Context) {
			var event models.TelemetryEvent
			if err := c.ShouldBindJSON(&event); err != nil {
				metrics.TelemetryIngestedTotal.WithLabelValues("unknown", "invalid_payload").Inc()
				c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
				return
			}

			if event.EventID == "" {
				event.EventID = uuid.NewString()
			}
			if event.Timestamp.IsZero() {
				event.Timestamp = time.Now().UTC()
			}
			if event.Environment == "" {
				event.Environment = "prod"
			}

			if err := producer.PublishTelemetry(c.Request.Context(), event); err != nil {
				metrics.TelemetryIngestedTotal.WithLabelValues(event.ServiceName, "broker_error").Inc()
				c.JSON(http.StatusServiceUnavailable, gin.H{"error": "failed to enqueue telemetry"})
				return
			}

			metrics.TelemetryIngestedTotal.WithLabelValues(event.ServiceName, "accepted").Inc()
			c.JSON(http.StatusAccepted, gin.H{
				"status":   "accepted",
				"event_id": event.EventID,
			})
		})

		// Human-in-the-loop Incident Control API
		v1.GET("/incidents", func(c *gin.Context) {
			status := c.Query("status")
			incidents, err := pgStore.ListIncidents(c.Request.Context(), status, 50)
			if err != nil {
				c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
				return
			}
			c.JSON(http.StatusOK, gin.H{"incidents": incidents, "count": len(incidents)})
		})

		v1.POST("/incidents/:id/approve", handleDecision(pgStore, true))
		v1.POST("/incidents/:id/reject", handleDecision(pgStore, false))
	}

	srv := &http.Server{
		Addr:         ":" + cfg.Port,
		Handler:      router,
		ReadTimeout:  5 * time.Second,
		WriteTimeout: 10 * time.Second,
	}

	go func() {
		log.Printf("PulseGuard Go Gateway listening on :%s", cfg.Port)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatalf("HTTP server error: %v", err)
		}
	}()

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit
	log.Println("Shutting down PulseGuard Go Gateway...")

	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer shutdownCancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		log.Printf("Forced shutdown: %v", err)
	}
}

func handleDecision(pgStore *store.PostgresStore, approve bool) gin.HandlerFunc {
	return func(c *gin.Context) {
		incidentID := c.Param("id")
		var req models.DecisionRequest
		if err := c.ShouldBindJSON(&req); err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
			return
		}

		incident, err := pgStore.DecideIncident(c.Request.Context(), incidentID, approve, req.Operator, req.Notes)
		if err != nil {
			switch {
			case errors.Is(err, store.ErrIncidentNotFound):
				c.JSON(http.StatusNotFound, gin.H{"error": "incident not found"})
			case errors.Is(err, store.ErrInvalidStateTransfer):
				c.JSON(http.StatusConflict, gin.H{"error": err.Error()})
			default:
				c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
			}
			return
		}

		decisionLabel := "rejected"
		if approve {
			decisionLabel = "approved"
		}
		metrics.IncidentDecisionsTotal.WithLabelValues(decisionLabel).Inc()

		c.JSON(http.StatusOK, gin.H{
			"message":  "incident decision recorded",
			"incident": incident,
		})
	}
}