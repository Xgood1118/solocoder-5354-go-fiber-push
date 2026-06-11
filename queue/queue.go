package queue

import (
	"errors"
	"sync"
	"sync/atomic"

	"push-service/models"
)

var (
	ErrQueueFull = errors.New("queue is full")
)

type PriorityQueue struct {
	high   chan *models.Task
	normal chan *models.Task
	low    chan *models.Task

	highLen   atomic.Int64
	normalLen atomic.Int64
	lowLen    atomic.Int64

	deadLetter     chan *models.Task
	deadLetterLen  atomic.Int64

	highCapacity   int
	normalCapacity int
	lowCapacity    int

	mu sync.RWMutex
}

func NewPriorityQueue(highCap, normalCap, lowCap, deadLetterCap int) *PriorityQueue {
	return &PriorityQueue{
		high:           make(chan *models.Task, highCap),
		normal:         make(chan *models.Task, normalCap),
		low:            make(chan *models.Task, lowCap),
		deadLetter:     make(chan *models.Task, deadLetterCap),
		highCapacity:   highCap,
		normalCapacity: normalCap,
		lowCapacity:    lowCap,
	}
}

func (q *PriorityQueue) Enqueue(task *models.Task) error {
	task.Status = models.TaskStatusPending

	switch task.Priority {
	case models.PriorityHigh:
		select {
		case q.high <- task:
			q.highLen.Add(1)
			return nil
		default:
			return ErrQueueFull
		}
	case models.PriorityNormal:
		select {
		case q.normal <- task:
			q.normalLen.Add(1)
			return nil
		default:
			return ErrQueueFull
		}
	case models.PriorityLow:
		select {
		case q.low <- task:
			q.lowLen.Add(1)
			return nil
		default:
			return ErrQueueFull
		}
	default:
		select {
		case q.normal <- task:
			q.normalLen.Add(1)
			return nil
		default:
			return ErrQueueFull
		}
	}
}

func (q *PriorityQueue) Dequeue() (*models.Task, bool) {
	select {
	case task := <-q.high:
		q.highLen.Add(-1)
		task.Status = models.TaskStatusProcessing
		return task, true
	default:
	}

	select {
	case task := <-q.normal:
		q.normalLen.Add(-1)
		task.Status = models.TaskStatusProcessing
		return task, true
	default:
	}

	select {
	case task := <-q.low:
		q.lowLen.Add(-1)
		task.Status = models.TaskStatusProcessing
		return task, true
	default:
	}

	return nil, false
}

func (q *PriorityQueue) HighChan() <-chan *models.Task {
	return q.high
}

func (q *PriorityQueue) NormalChan() <-chan *models.Task {
	return q.normal
}

func (q *PriorityQueue) LowChan() <-chan *models.Task {
	return q.low
}

func (q *PriorityQueue) DeadLetterChan() <-chan *models.Task {
	return q.deadLetter
}

func (q *PriorityQueue) EnqueueDeadLetter(task *models.Task) {
	task.Status = models.TaskStatusDead
	select {
	case q.deadLetter <- task:
		q.deadLetterLen.Add(1)
	default:
	}
}

func (q *PriorityQueue) DequeueDeadLetter() (*models.Task, bool) {
	select {
	case task := <-q.deadLetter:
		q.deadLetterLen.Add(-1)
		return task, true
	default:
		return nil, false
	}
}

func (q *PriorityQueue) Len() (high, normal, low, dead int) {
	return int(q.highLen.Load()), int(q.normalLen.Load()), int(q.lowLen.Load()), int(q.deadLetterLen.Load())
}

func (q *PriorityQueue) TotalLen() int {
	return int(q.highLen.Load() + q.normalLen.Load() + q.lowLen.Load())
}

func (q *PriorityQueue) Capacity() (high, normal, low int) {
	return q.highCapacity, q.normalCapacity, q.lowCapacity
}
