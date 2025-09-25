package tokenbucket

import (
	"errors"
	"sync"
	"time"
)

var ErrBucketEmpty = errors.New("token bucket is empty")

type RefillConfig struct {
	Rate  time.Duration
	Count uint
}

type TokenBucketConfig struct {
	Capcity      uint
	RefillConfig *RefillConfig
}

type TokenBucket struct {
	tokenCount uint
	capacity   uint
	refill     *RefillConfig
	done       chan struct{}
	mu         sync.Mutex
}

type Option func(*TokenBucketConfig)

func WithCapacity(capacity uint) Option {
	return func(tbc *TokenBucketConfig) {
		tbc.Capcity = capacity
	}
}

func WithRefillConfig(r *RefillConfig) Option {
	return func(tbc *TokenBucketConfig) {
		tbc.RefillConfig = r
	}
}

// New returns an instance of TokenBucket, applying
// the providing options to the default configuration.
//
// Note: configuration values for capacity, refill rate,
// and token refill count will default to 0.
func New(opts ...Option) *TokenBucket {
	tbc := &TokenBucketConfig{
		Capcity: 0,
		RefillConfig: &RefillConfig{
			Rate:  time.Second,
			Count: 0,
		},
	}
	for _, opt := range opts {
		opt(tbc)
	}
	bucket := &TokenBucket{
		tokenCount: 0,
		capacity:   tbc.Capcity,
		refill:     tbc.RefillConfig,
		done:       make(chan struct{}),
		mu:         sync.Mutex{},
	}
	bucket.fill()
	go bucket.refillTokens()
	return bucket
}

// Consume will take a token from the bucket
// if one is available and return nil, otherwise
// it will return an error denoting the bucket
// is empty.
func (t *TokenBucket) Consume() error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.tokenCount > 0 {
		t.tokenCount--
		return nil
	}
	return ErrBucketEmpty
}

// Close will close the bucket, and
// should not be called twice
func (t *TokenBucket) Close() {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.tokenCount = 0
	close(t.done)
}

func (t *TokenBucket) fill() {
	t.tokenCount = t.capacity
}

func (t *TokenBucket) refillTokens() {
	ticker := time.NewTicker(t.refill.Rate)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			t.mu.Lock()
			t.tokenCount = min(t.capacity, t.tokenCount+t.refill.Count)
			t.mu.Unlock()
		case <-t.done:
			return
		}
	}
}
