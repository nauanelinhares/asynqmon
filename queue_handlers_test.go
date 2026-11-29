package asynqmon

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hibiken/asynq"
)

func TestListQueueSnapshotsLimitsEachRequestAndPreservesOrder(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	names := []string{"last", "second", "middle", "fourth", "first"}
	started := [2]chan struct{}{make(chan struct{}, len(names)), make(chan struct{}, len(names))}
	release := make(chan struct{})
	type result struct {
		snapshots []*queueStateSnapshot
		err       error
	}
	results := make(chan result, 2)
	var requests sync.WaitGroup
	defer func() {
		cancel()
		requests.Wait()
	}()
	for _, requestStarted := range started {
		requests.Add(1)
		go func(requestStarted chan struct{}) {
			defer requests.Done()
			var active int32
			getQueueInfo := func(name string) (*asynq.QueueInfo, error) {
				if count := atomic.AddInt32(&active, 1); count > 4 {
					t.Errorf("request has %d concurrent lookups, want at most four", count)
				}
				defer atomic.AddInt32(&active, -1)
				requestStarted <- struct{}{}
				select {
				case <-release:
					return &asynq.QueueInfo{Queue: name}, nil
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			}
			snapshots, err := listQueueSnapshots(ctx, names, getQueueInfo)
			results <- result{snapshots, err}
		}(requestStarted)
	}
	// Both requests can fill four slots while all lookups are still blocked.
	for _, requestStarted := range started {
		for i := 0; i < 4; i++ {
			select {
			case <-requestStarted:
			case <-ctx.Done():
				t.Fatal("each request should reach four independent active lookups")
			}
		}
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

	got, err := listQueueSnapshots(ctx, []string{"first", "second"}, getQueueInfo)
	if got != nil || err != earliest {
		t.Fatalf("got snapshots %v and error %v, want nil snapshots and first queue error", got, err)
	}
}
