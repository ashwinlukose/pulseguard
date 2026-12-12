package middleware

import (
	"net/http"
	"sync"

	"github.com/ashwinlukose/pulseguard/gateway-go/internal/metrics"
	"github.com/gin-gonic/gin"
	"golang.org/x/time/rate"
)

type ServiceRateLimiter struct {
	mu       sync.RWMutex
	limiters map[string]*rate.Limiter
	rps      rate.Limit
	burst    int
}

func NewServiceRateLimiter(rps float64, burst int) *ServiceRateLimiter {
	return &ServiceRateLimiter{
		limiters: make(map[string]*rate.Limiter),
		rps:      rate.Limit(rps),
		burst:    burst,
	}
}

func (s *ServiceRateLimiter) getLimiter(key string) *rate.Limiter {
	s.mu.RLock()
	limiter, exists := s.limiters[key]
	s.mu.RUnlock()
	if exists {
		return limiter
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	// Double-check after acquiring write lock
	if limiter, exists = s.limiters[key]; exists {
		return limiter
	}
	limiter = rate.NewLimiter(s.rps, s.burst)
	s.limiters[key] = limiter
	return limiter
}

func (s *ServiceRateLimiter) Middleware() gin.HandlerFunc {
	return func(c *gin.Context) {
		serviceKey := c.GetHeader("X-Service-Name")
		if serviceKey == "" {
			serviceKey = c.ClientIP()
		}

		if !s.getLimiter(serviceKey).Allow() {
			metrics.RateLimitDroppedTotal.WithLabelValues(serviceKey).Inc()
			c.AbortWithStatusJSON(http.StatusTooManyRequests, gin.H{
				"error":   "rate_limit_exceeded",
				"message": "Token bucket exhausted for telemetry source",
				"source":  serviceKey,
			})
			return
		}
		c.Next()
	}
}