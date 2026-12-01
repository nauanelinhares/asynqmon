package asynqmon

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/gorilla/mux"
	"github.com/hibiken/asynq"
)

func TestListTasksWithQueueInfoReturnsListingErrorBeforeStats(t *testing.T) {
	listErr := errors.New("task listing failed")
	statsStarted := make(chan struct{})
	releaseStats := make(chan struct{})
	defer close(releaseStats)

	listTasks := func(string, ...asynq.ListOption) ([]*asynq.TaskInfo, error) {
		select {
		case <-statsStarted:
		case <-releaseStats:
		}
		return nil, listErr
	}
	getQueueInfo := func(string) (*asynq.QueueInfo, error) {
		close(statsStarted)
		<-releaseStats
		return &asynq.QueueInfo{}, nil
	}

	result := make(chan error, 1)
	go func() {
		_, _, err := listTasksWithQueueInfo("test", 10, 1, listTasks, getQueueInfo)
		result <- err
	}()

	select {
	case err := <-result:
		if err != listErr {
			t.Fatalf("error = %v, want %v", err, listErr)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("listTasksWithQueueInfo did not return while GetQueueInfo was blocked")
	}
}

type activeTasksInspectorStub struct {
	tasks       []*asynq.TaskInfo
	info        *asynq.QueueInfo
	servers     []*asynq.ServerInfo
	listErr     error
	infoErr     error
	serversErr  error
	serverCalls int
}

func (s *activeTasksInspectorStub) ListActiveTasks(string, ...asynq.ListOption) ([]*asynq.TaskInfo, error) {
	return s.tasks, s.listErr
}

func (s *activeTasksInspectorStub) GetQueueInfo(string) (*asynq.QueueInfo, error) {
	return s.info, s.infoErr
}

func (s *activeTasksInspectorStub) Servers() ([]*asynq.ServerInfo, error) {
	s.serverCalls++
	return s.servers, s.serversErr
}

func requestActiveTasks(inspector *activeTasksInspectorStub, path string) *httptest.ResponseRecorder {
	r := httptest.NewRequest(http.MethodGet, path, nil)
	r = mux.SetURLVars(r, map[string]string{"qname": "test"})
	w := httptest.NewRecorder()
	newListActiveTasksHandlerFunc(inspector, DefaultPayloadFormatter)(w, r)
	return w
}

func TestListActiveTasksEmptyPageSkipsServers(t *testing.T) {
	for _, tc := range []struct {
		name   string
		query  string
		active int
	}{
		{name: "opening empty queue"},
		{name: "empty page in nonempty queue", query: "?page=2", active: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			inspector := &activeTasksInspectorStub{
				info:       &asynq.QueueInfo{Queue: "test", Active: tc.active},
				serversErr: errors.New("worker lookup failed"),
			}
			w := requestActiveTasks(inspector, "/api/queues/test/active_tasks"+tc.query)
			if w.Code != http.StatusOK || inspector.serverCalls != 0 {
				t.Fatalf("status = %d, Servers calls = %d, body = %s", w.Code, inspector.serverCalls, w.Body)
			}
			var response listActiveTasksResponse
			if err := json.Unmarshal(w.Body.Bytes(), &response); err != nil {
				t.Fatal(err)
			}
			if response.Tasks == nil || len(response.Tasks) != 0 ||
				response.Stats == nil || response.Stats.Queue != "test" || response.Stats.Active != tc.active {
				t.Fatalf("unexpected response: %s", w.Body)
			}
		})
	}
}

func TestListActiveTasksPreservesWorkerTimestamps(t *testing.T) {
	started := time.Date(2026, 12, 1, 20, 0, 0, 0, time.UTC)
	deadline := started.Add(time.Minute)
	inspector := &activeTasksInspectorStub{
		tasks: []*asynq.TaskInfo{
			{ID: "running", Queue: "test"},
			{ID: "unmatched", Queue: "test", IsOrphaned: true},
		},
		info: &asynq.QueueInfo{Queue: "test", Active: 2},
		servers: []*asynq.ServerInfo{{ActiveWorkers: []*asynq.WorkerInfo{
			{TaskID: "running", Queue: "test", Started: started, Deadline: deadline},
			{TaskID: "running", Queue: "other", Started: deadline, Deadline: deadline},
		}}},
	}
	w := requestActiveTasks(inspector, "/api/queues/test/active_tasks")
	if w.Code != http.StatusOK || inspector.serverCalls != 1 {
		t.Fatalf("status = %d, Servers calls = %d, body = %s", w.Code, inspector.serverCalls, w.Body)
	}

	var response struct {
		Tasks []struct {
			ID       string `json:"id"`
			Started  string `json:"start_time"`
			Deadline string `json:"deadline"`
			Orphaned bool   `json:"is_orphaned"`
		} `json:"tasks"`
		Stats *queueStateSnapshot `json:"stats"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &response); err != nil {
		t.Fatal(err)
	}
	if len(response.Tasks) != 2 || response.Stats == nil || response.Stats.Active != 2 {
		t.Fatalf("unexpected response: %s", w.Body)
	}
	if task := response.Tasks[0]; task.ID != "running" || task.Started != started.Format(time.RFC3339) || task.Deadline != deadline.Format(time.RFC3339) {
		t.Errorf("unexpected running task: %+v", task)
	}
	if task := response.Tasks[1]; task.ID != "unmatched" || task.Started != "-" || task.Deadline != "-" || !task.Orphaned {
		t.Errorf("unexpected unmatched task: %+v", task)
	}
}

func TestListActiveTasksErrors(t *testing.T) {
	listErr := errors.New("asynq: queue does not exist")
	infoErr := errors.New("queue info failed")
	serversErr := errors.New("worker lookup failed")
	for _, tc := range []struct {
		name        string
		listErr     error
		infoErr     error
		want        error
		serverCalls int
	}{
		{name: "listing error takes precedence", listErr: listErr, infoErr: infoErr, want: listErr},
		{name: "queue info error", infoErr: infoErr, want: infoErr},
		{name: "server error for populated page", want: serversErr, serverCalls: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			inspector := &activeTasksInspectorStub{
				tasks:      []*asynq.TaskInfo{{ID: "running", Queue: "test"}},
				listErr:    tc.listErr,
				infoErr:    tc.infoErr,
				serversErr: serversErr,
			}
			w := requestActiveTasks(inspector, "/api/queues/test/active_tasks")
			if w.Code != http.StatusInternalServerError || w.Body.String() != tc.want.Error()+"\n" || inspector.serverCalls != tc.serverCalls {
				t.Fatalf("status = %d, Servers calls = %d, body = %s", w.Code, inspector.serverCalls, w.Body)
			}
		})
	}
}
