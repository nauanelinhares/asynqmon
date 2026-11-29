package asynqmon

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/hibiken/asynq"
)

func TestListQueueSnapshotsSharesLimitAndPreservesOrder(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	slots := make(chan struct{}, maxConcurrentQueueInfo)
	names := []string{"last", "middle", "first"}
	started := make(chan struct{}, 2*len(names))
	release := make(chan struct{})
	getQueueInfo := func(name string) (*asynq.QueueInfo, error) {
		started <- struct{}{}
		select {
		case <-release:
			return &asynq.QueueInfo{Queue: name}, nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	type result struct {
		snapshots []*queueStateSnapshot
		err       error
	}
	results := make(chan result, 2)
	var requests sync.WaitGroup
	for i := 0; i < 2; i++ {
		requests.Add(1)
		go func() {
			defer requests.Done()
			snapshots, err := listQueueSnapshots(ctx, names, getQueueInfo, slots)
			results <- result{snapshots, err}
		}()
	}
	defer requests.Wait()
	defer cancel()
	for i := 0; i < maxConcurrentQueueInfo; i++ {
		select {
		case <-started:
		case <-ctx.Done():
			t.Fatal("shared queue limit was never reached")
		}
	}
	select {
	case <-started:
		t.Fatal("concurrent requests exceeded the shared queue limit")
	case <-time.After(20 * time.Millisecond):
	}
	close(release)

	for i := 0; i < 2; i++ {
		got := <-results
		if got.err != nil {
			t.Fatal(got.err)
		}
		if len(got.snapshots) != len(names) {
			t.Fatalf("got %d queue snapshots, want %d", len(got.snapshots), len(names))
		}
		for index, name := range names {
			if got.snapshots[index].Queue != name {
				t.Errorf("snapshot %d: got %q, want %q", index, got.snapshots[index].Queue, name)
			}
		}
	}
}

func TestListQueueSnapshotsReturnsFirstErrorInQueueOrder(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	slots := make(chan struct{}, maxConcurrentQueueInfo)
	earliest := errors.New("first queue failed")
	later := errors.New("second queue failed")
	secondCalled := make(chan struct{})
	getQueueInfo := func(name string) (*asynq.QueueInfo, error) {
		if name == "first" {
			select {
			case <-secondCalled:
				return nil, earliest
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		close(secondCalled)
		return nil, later
	}

	got, err := listQueueSnapshots(ctx, []string{"first", "second"}, getQueueInfo, slots)
	if got != nil || err != earliest {
		t.Fatalf("got snapshots %v and error %v, want nil snapshots and first queue error", got, err)
	}
}
