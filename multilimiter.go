package datastruc

import (
	"context"
	"fmt"
	"time"

	"golang.org/x/time/rate"
)

type MultiLimiter []*rate.Limiter

func NewMultiLimiter() *MultiLimiter {
	return &MultiLimiter{}
}

func (m *MultiLimiter) Add(limit float64, interval time.Duration) *MultiLimiter {
	*m = append(*m, rate.NewLimiter(rate.Limit(limit/interval.Seconds()), int(limit)))
	return m
}

func (m *MultiLimiter) Wait(ctx context.Context, n int) error {
	return m.Wait(ctx, 1)
}

func (m *MultiLimiter) WaitN(ctx context.Context, n int) error {
	t := time.Now()
	if len(*m) == 1 {
		return (*m)[0].Wait(ctx)
	}

	var maxDelay time.Duration
	waitLimit := rate.InfDuration
	if deadline, ok := ctx.Deadline(); ok {
		waitLimit = deadline.Sub(t)
	}
	reservations := make([]*rate.Reservation, len(*m))
	for i, lim := range *m {
		reservations[i] = lim.ReserveN(t, n)
		if !reservations[i].OK() {
			for 0 <= i {
				reservations[i].Cancel()
				i--
			}
			return fmt.Errorf("rate: Wait(n=%d) exceeds limiter's burst %d", n, lim.Burst())
		} else if delay := reservations[i].DelayFrom(t); !reservations[i].OK() || waitLimit < delay {
			for 0 <= i {
				reservations[i].Cancel()
				i--
			}
			return fmt.Errorf("rate: Wait(n=%d) would exceed context deadline", n)
		} else if maxDelay < delay {
			maxDelay = delay
		}
	}

	d := time.Until(t.Add(maxDelay))
	if d <= 0 {
		return nil
	}

	// Wait if necessary
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		for i := len(reservations) - 1; 0 <= i; i-- {
			reservations[i].Cancel()
		}
		return ctx.Err()
	}
}
