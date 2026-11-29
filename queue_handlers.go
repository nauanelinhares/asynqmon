package asynqmon

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"sync"

	"github.com/gorilla/mux"

	"github.com/hibiken/asynq"
)

// ****************************************************************************
// This file defines:
//   - http.Handler(s) for queue related endpoints
// ****************************************************************************

const maxConcurrentQueueInfo = 4

func newListQueuesHandlerFunc(inspector *asynq.Inspector) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		ctx := r.Context()
		type result struct {
			snapshots []*queueStateSnapshot
			err       error
		}
		var response result
		if ctx.Err() == nil {
			// The Inspector cannot take a context. Keep the HTTP deadline independent of its reads.
			done := make(chan result, 1)
			go func() {
				qnames, err := inspector.Queues()
				if err != nil {
					done <- result{err: err}
					return
				}
				snapshots, err := listQueueSnapshots(ctx, qnames, inspector.GetQueueInfo)
				done <- result{snapshots: snapshots, err: err}
			}()
			select {
			case response = <-done:
			case <-ctx.Done():
			}
		}
		switch ctx.Err() {
		case context.DeadlineExceeded:
			http.Error(w, http.StatusText(http.StatusGatewayTimeout), http.StatusGatewayTimeout)
			return
		case context.Canceled:
			return
		}
		if response.err != nil {
			http.Error(w, response.err.Error(), http.StatusInternalServerError)
			return
		}
		payload := map[string]interface{}{"queues": response.snapshots}
		json.NewEncoder(w).Encode(payload)
	}
}

func listQueueSnapshots(
	ctx context.Context,
	qnames []string,
	getQueueInfo func(string) (*asynq.QueueInfo, error),
) ([]*queueStateSnapshot, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	snapshots := make([]*queueStateSnapshot, len(qnames))
	queueErrors := make([]error, len(qnames))
	slots := make(chan struct{}, maxConcurrentQueueInfo)
	var pending sync.WaitGroup

schedule:
	for i, qname := range qnames {
		select {
		case slots <- struct{}{}:
		case <-ctx.Done():
			break schedule
		}
		if ctx.Err() != nil {
			<-slots
			break
		}

		pending.Add(1)
		go func(index int, name string) {
			defer pending.Done()
			defer func() { <-slots }()
			info, err := getQueueInfo(name)
			if err != nil {
				queueErrors[index] = err
				cancel()
				return
			}
			snapshots[index] = toQueueStateSnapshot(info)
		}(i, qname)
	}
	pending.Wait()

	// Keep the same error precedence as a sequential read of qnames.
	for _, err := range queueErrors {
		if err != nil {
			return nil, err
		}
	}
	return snapshots, ctx.Err()
}

func newGetQueueHandlerFunc(inspector *asynq.Inspector) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		vars := mux.Vars(r)
		qname := vars["qname"]

		payload := make(map[string]interface{})
		qinfo, err := inspector.GetQueueInfo(qname)
		if err != nil {
			// TODO: Check for queue not found error.
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		payload["current"] = toQueueStateSnapshot(qinfo)

		// TODO: make this n a variable
		data, err := inspector.History(qname, 10)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		var dailyStats []*dailyStats
		for _, s := range data {
			dailyStats = append(dailyStats, toDailyStats(s))
		}
		payload["history"] = dailyStats
		json.NewEncoder(w).Encode(payload)
	}
}

func newDeleteQueueHandlerFunc(inspector *asynq.Inspector) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		vars := mux.Vars(r)
		qname := vars["qname"]
		if err := inspector.DeleteQueue(qname, false); err != nil {
			if errors.Is(err, asynq.ErrQueueNotFound) {
				http.Error(w, err.Error(), http.StatusNotFound)
				return
			}
			if errors.Is(err, asynq.ErrQueueNotEmpty) {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}
}

func newPauseQueueHandlerFunc(inspector *asynq.Inspector) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		vars := mux.Vars(r)
		qname := vars["qname"]
		if err := inspector.PauseQueue(qname); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}
}

func newResumeQueueHandlerFunc(inspector *asynq.Inspector) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		vars := mux.Vars(r)
		qname := vars["qname"]
		if err := inspector.UnpauseQueue(qname); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}
}

type listQueueStatsResponse struct {
	Stats map[string][]*dailyStats `json:"stats"`
}

func newListQueueStatsHandlerFunc(inspector *asynq.Inspector) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		qnames, err := inspector.Queues()
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		resp := listQueueStatsResponse{Stats: make(map[string][]*dailyStats)}
		const numdays = 90 // Get stats for the last 90 days.
		for _, qname := range qnames {
			stats, err := inspector.History(qname, numdays)
			if err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			resp.Stats[qname] = toDailyStatsList(stats)
		}
		if err := json.NewEncoder(w).Encode(resp); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
	}
}
