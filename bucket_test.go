package tokenbucket

import (
	"testing"
	"time"
)

func TestTokenBucket(t *testing.T) {
	t.Run("empty bucket, never refills", func(t *testing.T) {
		bucket := New(
			WithCapacity(1),
			WithRefillConfig(&RefillConfig{
				Count: 0,
				Rate:  1 * time.Second,
			}),
		)
		err := bucket.Consume()
		if err != nil {
			t.Fatalf("expected no error, but got one: %s", err)
		}
		err = bucket.Consume()
		if err == nil {
			t.Fatalf("expected an error, but didn't got one")
		}
	})

	t.Run("empty bucket, refills after 1 second, sleeps for 1 second", func(t *testing.T) {
		bucket := New(
			WithCapacity(5),
			WithRefillConfig(&RefillConfig{
				Count: 5,
				Rate:  1 * time.Second,
			}),
		)
		for range 5 {
			err := bucket.Consume()
			if err != nil {
				t.Fatalf("expected no error, but got one: %s", err)
			}
		}
		time.Sleep(1 * time.Second)
		for range 5 {
			err := bucket.Consume()
			if err != nil {
				t.Fatalf("expected no error, but got one: %s", err)
			}
		}
	})

	t.Run("full bucket, never refills", func(t *testing.T) {
		bucket := New(WithCapacity(10))
		for range 10 {
			err := bucket.Consume()
			if err != nil {
				t.Fatalf("expected no error, but got one: %s", err)
			}
		}
		err := bucket.Consume()
		if err == nil {
			t.Fatalf("expected an error, but didn't got one")
		}
	})

	t.Run("bucket closes mid refill", func(t *testing.T) {
		bucket := New(
			WithCapacity(10),
			WithRefillConfig(&RefillConfig{
				Rate:  1 * time.Second,
				Count: 10,
			}),
		)
		for range 10 {
			err := bucket.Consume()
			if err != nil {
				t.Fatalf("expected no error, but got one: %s", err)
			}
		}
		time.Sleep(500)
		bucket.Close()
		err := bucket.Consume()
		if err == nil {
			t.Fatalf("expected an error, but didn't got one")
		}
	})
}
