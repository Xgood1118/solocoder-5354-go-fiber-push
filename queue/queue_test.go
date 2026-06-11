package queue

import (
	"testing"

	"push-service/models"
)

func TestPriorityQueue_EnqueueDequeue(t *testing.T) {
	q := NewPriorityQueue(10, 10, 10, 10)

	task1 := &models.Task{ID: "1", Priority: models.PriorityHigh}
	task2 := &models.Task{ID: "2", Priority: models.PriorityNormal}
	task3 := &models.Task{ID: "3", Priority: models.PriorityLow}

	if err := q.Enqueue(task1); err != nil {
		t.Fatalf("enqueue high failed: %v", err)
	}
	if err := q.Enqueue(task2); err != nil {
		t.Fatalf("enqueue normal failed: %v", err)
	}
	if err := q.Enqueue(task3); err != nil {
		t.Fatalf("enqueue low failed: %v", err)
	}

	high, normal, low, _ := q.Len()
	if high != 1 || normal != 1 || low != 1 {
		t.Fatalf("unexpected queue lengths: high=%d normal=%d low=%d", high, normal, low)
	}

	task, ok := q.Dequeue()
	if !ok || task.ID != "1" {
		t.Fatalf("expected high priority task first, got %v", task)
	}
	if task.Status != models.TaskStatusProcessing {
		t.Fatalf("expected status processing, got %s", task.Status)
	}

	task, ok = q.Dequeue()
	if !ok || task.ID != "2" {
		t.Fatalf("expected normal priority task second, got %v", task)
	}

	task, ok = q.Dequeue()
	if !ok || task.ID != "3" {
		t.Fatalf("expected low priority task third, got %v", task)
	}

	_, ok = q.Dequeue()
	if ok {
		t.Fatal("expected empty queue")
	}
}

func TestPriorityQueue_QueueFull(t *testing.T) {
	q := NewPriorityQueue(2, 2, 2, 2)

	for i := 0; i < 2; i++ {
		task := &models.Task{ID: string(rune('0' + i)), Priority: models.PriorityHigh}
		if err := q.Enqueue(task); err != nil {
			t.Fatalf("enqueue failed: %v", err)
		}
	}

	task := &models.Task{ID: "overflow", Priority: models.PriorityHigh}
	if err := q.Enqueue(task); err != ErrQueueFull {
		t.Fatalf("expected ErrQueueFull, got %v", err)
	}
}

func TestPriorityQueue_DeadLetter(t *testing.T) {
	q := NewPriorityQueue(10, 10, 10, 10)

	task := &models.Task{ID: "dead1", Priority: models.PriorityNormal}
	q.EnqueueDeadLetter(task)

	_, _, _, dead := q.Len()
	if dead != 1 {
		t.Fatalf("expected 1 dead letter, got %d", dead)
	}

	dTask, ok := q.DequeueDeadLetter()
	if !ok || dTask.ID != "dead1" {
		t.Fatalf("expected dead letter task, got %v", dTask)
	}
	if dTask.Status != models.TaskStatusDead {
		t.Fatalf("expected dead status, got %s", dTask.Status)
	}
}

func TestPriorityQueue_TotalLen(t *testing.T) {
	q := NewPriorityQueue(10, 10, 10, 10)

	q.Enqueue(&models.Task{ID: "1", Priority: models.PriorityHigh})
	q.Enqueue(&models.Task{ID: "2", Priority: models.PriorityNormal})
	q.Enqueue(&models.Task{ID: "3", Priority: models.PriorityLow})

	total := q.TotalLen()
	if total != 3 {
		t.Fatalf("expected total 3, got %d", total)
	}
}
