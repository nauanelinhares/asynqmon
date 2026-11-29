package asynqmon

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hibiken/asynq"
	"github.com/redis/go-redis/v9"
)

type deadlineTestRedisOpt struct {
	started chan struct{}
	release chan struct{}
}

func (opt deadlineTestRedisOpt) MakeRedisClient() interface{} {
	client := redis.NewClient(&redis.Options{Addr: "127.0.0.1:0"})
	client.AddHook(opt)
	return client
}

func (opt deadlineTestRedisOpt) DialHook(next redis.DialHook) redis.DialHook { return next }

func (opt deadlineTestRedisOpt) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return next
}

func (opt deadlineTestRedisOpt) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		if cmd.Name() != "smembers" {
			return next(ctx, cmd)
		}
		close(opt.started)
		<-opt.release
		cmd.(*redis.StringSliceCmd).SetVal(nil)
		return nil
	}
}

func TestListQueuesRouteReturnsGatewayTimeout(t *testing.T) {
	redisOpt := deadlineTestRedisOpt{started: make(chan struct{}), release: make(chan struct{})}
	handler := New(Options{RedisConnOpt: redisOpt})
	defer handler.Close()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), time.Second)
		defer cancel()
		handler.ServeHTTP(w, r.WithContext(ctx))
	}))
	defer server.Close()
	defer close(redisOpt.release)

	client := server.Client()
	client.Timeout = 5 * time.Second
	response, err := client.Get(server.URL + "/api/queues")
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	select {
	case <-redisOpt.started:
	default:
		t.Fatal("Redis lookup did not start")
	}
	if response.StatusCode != http.StatusGatewayTimeout {
		t.Errorf("status = %d, want %d", response.StatusCode, http.StatusGatewayTimeout)
	}
}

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
