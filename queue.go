package datastruc

import (
	"container/heap"
	"sync"
	"time"
)

type PriorityQueueItem[T any] struct {
	Value    T
	Deadline time.Time
	index    int
}

type PriorityQueue[T any] []*PriorityQueueItem[T]

func (pq PriorityQueue[T]) Len() int {
	return len(pq)
}

func (pq PriorityQueue[T]) Less(i, j int) bool {
	return pq[i].Deadline.Before(pq[j].Deadline)
}

func (pq PriorityQueue[T]) Swap(i, j int) {
	pq[i], pq[j] = pq[j], pq[i]
	pq[i].index, pq[j].index = i, j
}

func (pq *PriorityQueue[T]) Push(x any) {
	item := x.(*PriorityQueueItem[T])
	item.index = len(*pq)
	*pq = append(*pq, item)
}

func (pq *PriorityQueue[T]) Pop() any {
	item := (*pq)[len(*pq)-1]
	*pq = (*pq)[:len(*pq)-1]
	return item
}

type Equaler[T any] interface {
	Equal(T) bool
}

type DelayQueue[T Equaler[T]] struct {
	mu     sync.Mutex
	pq     PriorityQueue[T]
	wakeup chan struct{}
	output chan<- T
	quit   chan struct{}
	wg     sync.WaitGroup
}

func NewDelayQueue[T Equaler[T]](output chan<- T) *DelayQueue[T] {
	dq := &DelayQueue[T]{
		wakeup: make(chan struct{}, 1),
		output: output,
		quit:   make(chan struct{}),
	}

	dq.wg.Go(func() {
		timer := time.NewTimer(time.Hour)
		timer.Stop() // get an inactive ticker
		defer timer.Stop()

		// priority queue with delay
		for {
			dq.mu.Lock()
			if dq.pq.Len() == 0 {
				dq.mu.Unlock()
				select {
				case <-dq.quit:
					return
				case <-dq.wakeup:
					continue
				}
			}

			item := dq.pq[0]
			if now := time.Now(); !now.Before(item.Deadline) {
				heap.Pop(&dq.pq)
				dq.mu.Unlock()

				dq.output <- item.Value
			} else {
				timer.Reset(time.Until(item.Deadline))
				dq.mu.Unlock()

				select {
				case <-dq.quit:
					return
				case <-dq.wakeup:
					timer.Stop()
				case <-timer.C:
					// no-op
				}
			}
		}
	})
	return dq
}

func (dq *DelayQueue[T]) Len() int {
	dq.mu.Lock()
	n := len(dq.pq)
	dq.mu.Unlock()
	return n
}

func (dq *DelayQueue[T]) Push(value T, delay time.Duration) {
	item := &PriorityQueueItem[T]{
		Value:    value,
		Deadline: time.Now().Add(delay),
	}
	dq.mu.Lock()
	heap.Push(&dq.pq, item)
	isFirst := item.index == 0
	dq.mu.Unlock()

	if isFirst {
		select {
		case dq.wakeup <- struct{}{}:
			// no-op
		default:
			// will already wakeup
		}
	}
}

func (dq *DelayQueue[T]) Update(value T, delay time.Duration) bool {
	dq.mu.Lock()
	for index, item := range dq.pq {
		if item.Value.Equal(value) {
			item.Deadline = time.Now().Add(delay)
			heap.Fix(&dq.pq, index)
			isFirst := item.index == 0
			dq.mu.Unlock()

			if isFirst {
				select {
				case dq.wakeup <- struct{}{}:
					// no-op
				default:
					// will already wakeup
				}
			}
			return true
		}
	}
	dq.mu.Unlock()
	return false
}

func (dq *DelayQueue[T]) Remove(value T) bool {
	dq.mu.Lock()
	for index, item := range dq.pq {
		if item.Value.Equal(value) {
			heap.Remove(&dq.pq, index)
			dq.mu.Unlock()
			return true
		}
	}
	dq.mu.Unlock()
	return false
}

// Stop stops the delay queue and returns all items still in queue (sorted by deadline).
func (dq *DelayQueue[T]) Stop() ([]T, []time.Time) {
	close(dq.quit)
	dq.wg.Wait()

	n := dq.pq.Len()
	if n == 0 {
		return nil, nil
	}
	queue := make([]T, 0, n)
	deadlines := make([]time.Time, 0, n)
	for 0 < dq.pq.Len() {
		queue = append(queue, dq.pq[0].Value)
		deadlines = append(deadlines, dq.pq[0].Deadline)
		heap.Pop(&dq.pq)
	}
	return queue, deadlines
}
