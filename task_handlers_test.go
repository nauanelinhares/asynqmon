package asynqmon

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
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

func TestTaskHeaderOptionsAcrossPages(t *testing.T) {
	first := make([]*asynq.TaskInfo, taskHeaderSearchBatchSize)
	for i := range first {
		first[i] = &asynq.TaskInfo{Headers: map[string]string{"source": "api"}}
	}
	first[0] = &asynq.TaskInfo{}
	second := []*asynq.TaskInfo{
		{Headers: map[string]string{"source": "api", "tenant": "sample"}},
		{Headers: map[string]string{"source": "", "late": "sample"}},
		{Headers: map[string]string{"source": "import"}},
	}
	for _, tt := range []struct {
		body string
		want []string
	}{
		{"{}", []string{"late", "source", "tenant"}},
		{"{\"name\":\"source\"}", []string{"", "api", "import"}},
		{"{\"name\":\"source\",\"query\":\"POR\"}", []string{"import"}},
		{"{\"name\":\"missing\"}", []string{}},
	} {
		calls := 0
		list := func(...asynq.ListOption) ([]*asynq.TaskInfo, error) {
			calls++
			if calls == 1 {
				return first, nil
			}
			return second, nil
		}
		w := httptest.NewRecorder()
		r := httptest.NewRequest(http.MethodPost, "/?header_options=1", strings.NewReader(tt.body))
		_, _, shouldList := listTaskPage(w, r, len(first)+len(second), list)
		var result taskHeaderOptions
		if err := json.Unmarshal(w.Body.Bytes(), &result); err != nil ||
			shouldList || w.Code != http.StatusOK || calls != 2 ||
			result.Limited || !slices.Equal(result.Options, tt.want) {
			t.Fatalf("unexpected discovery response for %s: %+v, status %d, calls %d, decode error %v", tt.body, result, w.Code, calls, err)
		}
	}
}

func TestTaskHeaderOptionsLimit(t *testing.T) {
	headers := map[string]string{}
	for i := 0; i <= taskHeaderOptionLimit; i++ {
		headers[fmt.Sprintf("header-%03d", i)] = ""
	}
	calls := 0
	list := func(...asynq.ListOption) ([]*asynq.TaskInfo, error) {
		calls++
		return []*asynq.TaskInfo{{Headers: headers}}, nil
	}
	result, err := findTaskHeaderOptions(context.Background(), 1000, list, nil, "")
	if err != nil || !result.Limited || len(result.Options) != taskHeaderOptionLimit || calls != 1 {
		t.Fatalf("expected discovery to stop at the option cap, got %d options in %d calls", len(result.Options), calls)
	}
}

func TestTaskHeaderSummary(t *testing.T) {
	if result := summarizeTaskHeaders(nil); result != nil {
		t.Fatalf("empty headers produced a preview: %+v", result)
	}
	longValue := strings.Repeat("á", 80)
	headers := map[string]string{"z-key": "hidden", "a-key": longValue, "b-key": ""}
	result := summarizeTaskHeaders(headers)
	want := []taskHeaderPreview{{Name: "a-key", Value: strings.Repeat("á", 72) + "…"}, {Name: "b-key"}}
	if result.Count != 3 || !slices.Equal(result.Entries, want) || headers["a-key"] != longValue {
		t.Fatalf("unexpected bounded header summary: %+v", result)
	}
}
