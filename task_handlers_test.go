package asynqmon

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/hibiken/asynq"
)

func TestListTaskPageWithHeaderFilter(t *testing.T) {
	firstBatch := make([]*asynq.TaskInfo, taskHeaderSearchBatchSize)
	for i := range firstBatch {
		firstBatch[i] = &asynq.TaskInfo{}
	}
	secondBatch := []*asynq.TaskInfo{
		{ID: "first", Headers: map[string]string{"test-header": "sample"}},
		{ID: "second", Headers: map[string]string{"test-header": "sample"}},
		{ID: "empty", Headers: map[string]string{"test-header": ""}},
		{ID: "different-case", Headers: map[string]string{"Test-Header": "sample"}},
	}

	for _, test := range []struct {
		name, query, filter, wantID string
		wantCount                   int
	}{
		{"exact match on second result page", "?page=2&size=1", "{\"name\":\"test-header\",\"value\":\"sample\"}", "second", 2},
		{"name only includes empty value", "?page=3&size=1", "{\"name\":\"test-header\"}", "empty", 3},
		{"explicit empty value", "", "{\"name\":\"test-header\",\"value\":\"\"}", "empty", 1},
		{"no results", "", "{\"name\":\"test-header\",\"value\":\"different\"}", "", 0},
	} {
		t.Run(test.name, func(t *testing.T) {
			calls := 0
			list := func(...asynq.ListOption) ([]*asynq.TaskInfo, error) {
				calls++
				if calls == 1 {
					return firstBatch, nil
				}
				return secondBatch, nil
			}
			w := httptest.NewRecorder()
			r := httptest.NewRequest(http.MethodPost, "/"+test.query, strings.NewReader(test.filter))
			tasks, count, ok := listTaskPage(w, r, len(firstBatch)+len(secondBatch), list)
			if !ok || count == nil || *count != test.wantCount || calls != 2 {
				t.Fatalf("list result ok=%v, count=%v, calls=%d", ok, count, calls)
			}
			if test.wantID == "" {
				if len(tasks) != 0 {
					t.Fatalf("got %d tasks, want none", len(tasks))
				}
			} else if len(tasks) != 1 || tasks[0].ID != test.wantID {
				t.Fatalf("expected only task %q, got %d tasks", test.wantID, len(tasks))
			}
		})
	}
}

func TestListTaskPageWithoutHeaderFilter(t *testing.T) {
	calls := 0
	list := func(...asynq.ListOption) ([]*asynq.TaskInfo, error) {
		calls++
		return nil, nil
	}
	w := httptest.NewRecorder()
	r := httptest.NewRequest(http.MethodGet, "/?page=3&size=20", nil)
	_, count, ok := listTaskPage(w, r, 1000, list)
	if !ok || count != nil || calls != 1 {
		t.Fatalf("unfiltered request ok=%v, count=%v, calls=%d", ok, count, calls)
	}
}
