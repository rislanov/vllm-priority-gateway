package analytics

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rislanov/vllm-priority-gateway/internal/domain"
	"github.com/rislanov/vllm-priority-gateway/internal/gateway"
)

func TestRecorderFlushesAtBatchThreshold(t *testing.T) {
	store := newFakeRecordStore()
	recorder := newRecorder(store, 0, nil, recorderSettings{queueCapacity: 4, batchSize: 2})
	t.Cleanup(func() { closeRecorder(t, recorder) })

	reserveAndCompleteResponse(t, recorder, recordEvent("request-1"))
	reserveAndCompleteResponse(t, recorder, recordEvent("request-2"))

	batch := awaitBatch(t, store)
	if got := requestIDs(batch); !reflect.DeepEqual(got, []string{"request-1", "request-2"}) {
		t.Fatalf("batch request IDs = %v", got)
	}
}

func TestRecorderFlushesPendingRowsOnTimer(t *testing.T) {
	flush := make(chan time.Time)
	dequeued := make(chan struct{}, 1)
	store := newFakeRecordStore()
	recorder := newRecorder(store, 0, nil, recorderSettings{
		queueCapacity: 4,
		batchSize:     3,
		flush:         flush,
		afterDequeue:  func() { dequeued <- struct{}{} },
	})
	t.Cleanup(func() { closeRecorder(t, recorder) })

	reserveAndCompleteResponse(t, recorder, recordEvent("timed-request"))
	awaitSignal(t, dequeued, "recorder dequeue")
	flush <- time.Unix(1_800_000_000, 0)

	batch := awaitBatch(t, store)
	if got := requestIDs(batch); !reflect.DeepEqual(got, []string{"timed-request"}) {
		t.Fatalf("timed batch request IDs = %v", got)
	}
}

func TestRecorderDropsWithoutWaitingWhenQueueIsFull(t *testing.T) {
	releaseInsert := make(chan struct{})
	release := sync.OnceFunc(func() { close(releaseInsert) })
	store := newFakeRecordStore()
	store.insertBlock = releaseInsert
	recorder := newRecorder(store, 0, nil, recorderSettings{
		queueCapacity: 1,
		batchSize:     1,
	})
	t.Cleanup(func() {
		release()
		closeRecorder(t, recorder)
	})

	reserveAndCompleteResponse(t, recorder, recordEvent("request-in-writer"))
	awaitSignal(t, store.insertStarted, "writer start")
	reserveAndCompleteResponse(t, recorder, recordEvent("request-in-queue"))

	returned := make(chan struct{})
	go func() {
		reserveAndCompleteResponse(t, recorder, recordEvent("request-blocked"))
		close(returned)
	}()
	select {
	case <-returned:
	case <-time.After(time.Second):
		t.Fatal("handoff blocked")
	}
	if got := recorder.Snapshot(); got.QueueFull != 1 || got.Depth != 1 || !recorder.Healthy() {
		t.Fatal(got)
	}
	release()
	for _, id := range []string{"request-in-writer", "request-in-queue", "recovered"} {
		if id == "recovered" {
			reserveAndCompleteResponse(t, recorder, recordEvent(id))
		}
		if got := awaitBatch(t, store)[0].RequestID; got != id {
			t.Fatalf("got %s want %s", got, id)
		}
	}
}

func TestRecorderRejectsAlreadyCanceledReservationWhenCapacityIsAvailable(t *testing.T) {
	store := newFakeRecordStore()
	recorder := newRecorder(store, 0, nil, recorderSettings{queueCapacity: 1, batchSize: 1})
	t.Cleanup(func() { closeRecorder(t, recorder) })
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	for index := 0; index < 128; index++ {
		requestID := "already-canceled-" + strconv.Itoa(index)
		_, rollback, reserved := recorder.ReserveResponseComplete(ctx, requestID)
		if reserved {
			rollback()
			t.Fatalf("already-canceled reservation %d acquired available capacity", index)
		}
	}
}

func TestClosedRecorderHandleOwnership(t *testing.T) {
	r := newRecorder(newFakeRecordStore(), 0, nil, recorderSettings{})
	first, rollback, _ := r.ReserveResponseComplete(context.Background(), "same")
	first.StageResponseComplete(recordEvent("same"))
	closeRecorder(t, r)
	second, undo, ok := r.ReserveResponseComplete(context.Background(), "same")
	if !ok {
		t.Fatal("closed reservation refused")
	}
	second.StageResponseComplete(recordEvent("same"))
	undo()
	r.ResponseComplete(second)
	copyHandle := *first.(*completionReservation)
	r.ResponseComplete(&copyHandle)
	(&Recorder{}).ResponseComplete(first)
	if r.Snapshot().Closed != 0 {
		t.Fatal("spurious loss")
	}
	r.ResponseComplete(first)
	rollback()
	r.ResponseComplete(first)
	if r.Snapshot().Closed != 1 {
		t.Fatal(r.Snapshot())
	}
}

func TestRecorderStaleRollbackCannotReleaseReusedRequestID(t *testing.T) {
	store := newFakeRecordStore()
	recorder := newRecorder(store, 0, nil, recorderSettings{queueCapacity: 1, batchSize: 1})
	t.Cleanup(func() { closeRecorder(t, recorder) })

	firstReservation, staleRollback, reserved := recorder.ReserveResponseComplete(context.Background(), "reused-request")
	if !reserved {
		t.Fatal("first reservation was refused")
	}
	firstReservation.StageResponseComplete(recordEvent("reused-request"))
	recorder.ResponseComplete(firstReservation)
	_ = awaitBatch(t, store)

	secondReservation, _, reserved := recorder.ReserveResponseComplete(context.Background(), "reused-request")
	if !reserved {
		t.Fatal("reused request ID reservation was refused after prior completion")
	}
	staleRollback()
	secondReservation.StageResponseComplete(recordEvent("reused-request"))
	recorder.ResponseComplete(secondReservation)
	batch := awaitBatch(t, store)
	if got := requestIDs(batch); !reflect.DeepEqual(got, []string{"reused-request"}) {
		t.Fatalf("persisted reused request IDs = %v", got)
	}
}

func TestRecorderCloseDrainsAndFlushesPendingRows(t *testing.T) {
	store := newFakeRecordStore()
	recorder := newRecorder(store, 0, nil, recorderSettings{queueCapacity: 8, batchSize: 10})
	for _, id := range []string{"request-1", "request-2", "request-3"} {
		reserveAndCompleteResponse(t, recorder, recordEvent(id))
	}

	closeRecorder(t, recorder)
	batch := awaitBatch(t, store)
	if got := requestIDs(batch); !reflect.DeepEqual(got, []string{"request-1", "request-2", "request-3"}) {
		t.Fatalf("drained batch request IDs = %v", got)
	}
}

func TestRecorderContinuesAfterFailedBatchAndReportsEachLostRow(t *testing.T) {
	store := newFakeRecordStore()
	writeErr := errors.New("database unavailable")
	store.insertErrors[1] = writeErr
	var failures atomic.Int64
	var logs bytes.Buffer
	recorder := newRecorder(store, 0, func() { failures.Add(1) }, recorderSettings{
		queueCapacity: 8,
		batchSize:     2,
		logger:        slog.New(slog.NewJSONHandler(&logs, nil)),
	})

	for _, id := range []string{"failed-1", "failed-2", "later-1", "later-2"} {
		event := recordEvent(id)
		event.Client = "secret-client-name"
		event.Model = "secret-model-name"
		reserveAndCompleteResponse(t, recorder, event)
	}
	first := awaitBatch(t, store)
	second := awaitBatch(t, store)
	if got := requestIDs(first); !reflect.DeepEqual(got, []string{"failed-1", "failed-2"}) {
		t.Fatalf("failed batch request IDs = %v", got)
	}
	if got := requestIDs(second); !reflect.DeepEqual(got, []string{"later-1", "later-2"}) {
		t.Fatalf("later batch request IDs = %v", got)
	}
	if failures.Load() != 2 {
		t.Fatalf("persistence failure callbacks = %d, want 2 lost rows", failures.Load())
	}
	if output := logs.String(); !strings.Contains(output, `"count":2`) || !strings.Contains(output, `"firstRequestId":"failed-1"`) ||
		strings.Contains(output, "secret-client-name") || strings.Contains(output, "secret-model-name") {
		t.Fatalf("unsafe or incomplete persistence log = %s", output)
	}

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := recorder.Close(ctx); !errors.Is(err, writeErr) {
		t.Fatalf("Close() error = %v, want %v", err, writeErr)
	}
}

func TestRecorderHealthRecoversAfterSuccessfulWrite(t *testing.T) {
	store := newFakeRecordStore()
	writeErr := errors.New("database unavailable")
	store.insertErrors[1] = writeErr
	recorder := newRecorder(store, 0, nil, recorderSettings{queueCapacity: 2, batchSize: 1})
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := recorder.Close(ctx); !errors.Is(err, writeErr) {
			t.Errorf("Close() error = %v, want %v", err, writeErr)
		}
	})

	reserveAndCompleteResponse(t, recorder, recordEvent("failed"))
	awaitBatch(t, store)
	eventuallyRecorderHealth(t, recorder, false)

	reserveAndCompleteResponse(t, recorder, recordEvent("recovered"))
	awaitBatch(t, store)
	eventuallyRecorderHealth(t, recorder, true)
}

func eventuallyRecorderHealth(t *testing.T, recorder *Recorder, want bool) {
	t.Helper()
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if recorder.Healthy() == want {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("Recorder.Healthy() = %t, want %t", recorder.Healthy(), want)
}

func TestRecorderCleansUpRetentionAtStartup(t *testing.T) {
	now := time.Unix(1_800_000_000, 0).UTC()
	retention := 90 * 24 * time.Hour
	store := newFakeRecordStore()
	recorder := newRecorder(store, retention, nil, recorderSettings{
		queueCapacity: 1,
		batchSize:     1,
		now:           func() time.Time { return now },
	})
	t.Cleanup(func() { closeRecorder(t, recorder) })

	cutoff := awaitCleanup(t, store)
	if want := now.Add(-retention); !cutoff.Equal(want) {
		t.Fatalf("startup cleanup cutoff = %s, want %s", cutoff, want)
	}
}

func TestRecorderPersistsWhileRetentionCleanupIsBlocked(t *testing.T) {
	releaseCleanup := make(chan struct{})
	store := newFakeRecordStore()
	store.cleanupBlock = releaseCleanup
	recorder := newRecorder(store, 24*time.Hour, nil, recorderSettings{
		queueCapacity: 1,
		batchSize:     1,
		now:           func() time.Time { return time.Unix(1_800_000_000, 0).UTC() },
	})
	t.Cleanup(func() {
		close(releaseCleanup)
		closeRecorder(t, recorder)
	})
	_ = awaitCleanup(t, store)

	reserveAndCompleteResponse(t, recorder, recordEvent("during-cleanup"))
	if batch := awaitBatch(t, store); len(batch) != 1 || batch[0].RequestID != "during-cleanup" {
		t.Fatalf("persisted batch = %+v", batch)
	}
}

func TestRecorderWriterSuccessDoesNotMaskCleanupFailure(t *testing.T) {
	startedAt := time.Unix(1_800_000_000, 0).UTC()
	actualNow := startedAt
	cleanupTicks := make(chan time.Time)
	store := newFakeRecordStore()
	store.cleanupErrors[1] = errors.New("cleanup unavailable")
	recorder := newRecorder(store, 24*time.Hour, nil, recorderSettings{
		queueCapacity: 1,
		batchSize:     1,
		cleanup:       cleanupTicks,
		now:           func() time.Time { return actualNow },
	})
	t.Cleanup(func() { closeRecorder(t, recorder) })
	_ = awaitCleanup(t, store)
	eventuallyRecorderHealth(t, recorder, false)

	reserveAndCompleteResponse(t, recorder, recordEvent("writer-recovers"))
	_ = awaitBatch(t, store)
	if recorder.Healthy() {
		t.Fatal("successful writer operation masked the independent cleanup failure")
	}

	actualNow = startedAt.Add(time.Hour)
	cleanupTicks <- actualNow
	_ = awaitCleanup(t, store)
	eventuallyRecorderHealth(t, recorder, true)
}

func TestRecorderRunsRetentionCleanupAtMostHourly(t *testing.T) {
	startedAt := time.Unix(1_800_000_000, 0).UTC()
	actualNow := startedAt
	var clockMu sync.Mutex
	now := func() time.Time {
		clockMu.Lock()
		defer clockMu.Unlock()
		return actualNow
	}
	setNow := func(value time.Time) {
		clockMu.Lock()
		actualNow = value
		clockMu.Unlock()
	}
	cleanupTicks := make(chan time.Time)
	tickHandled := make(chan struct{}, 4)
	store := newFakeRecordStore()
	recorder := newRecorder(store, 24*time.Hour, nil, recorderSettings{
		queueCapacity:    1,
		batchSize:        1,
		cleanup:          cleanupTicks,
		now:              now,
		afterCleanupTick: func() { tickHandled <- struct{}{} },
	})
	t.Cleanup(func() { closeRecorder(t, recorder) })
	_ = awaitCleanup(t, store)

	setNow(startedAt.Add(30 * time.Minute))
	cleanupTicks <- startedAt.Add(2 * time.Hour)
	awaitSignal(t, tickHandled, "sub-hour cleanup tick")
	if calls := store.cleanupCallCount(); calls != 1 {
		t.Fatalf("cleanup calls after 30 minutes = %d, want startup only", calls)
	}

	setNow(startedAt.Add(time.Hour))
	cleanupTicks <- startedAt.Add(30 * time.Minute)
	cutoff := awaitCleanup(t, store)
	awaitSignal(t, tickHandled, "hourly cleanup tick")
	if want := startedAt.Add(time.Hour - 24*time.Hour); !cutoff.Equal(want) {
		t.Fatalf("hourly cleanup cutoff = %s, want %s", cutoff, want)
	}

	setNow(startedAt.Add(90 * time.Minute))
	cleanupTicks <- startedAt.Add(3 * time.Hour)
	awaitSignal(t, tickHandled, "stale duplicate cleanup tick")
	if calls := store.cleanupCallCount(); calls != 2 {
		t.Fatalf("cleanup calls within an actual hour = %d, want 2 total", calls)
	}
}

func TestRecorderDisablesRetentionCleanupAtZero(t *testing.T) {
	cleanupTicks := make(chan time.Time)
	started := make(chan struct{})
	tickHandled := make(chan struct{}, 1)
	store := newFakeRecordStore()
	recorder := newRecorder(store, 0, nil, recorderSettings{
		queueCapacity:    1,
		batchSize:        1,
		cleanup:          cleanupTicks,
		onStart:          func() { close(started) },
		afterCleanupTick: func() { tickHandled <- struct{}{} },
	})
	t.Cleanup(func() { closeRecorder(t, recorder) })
	awaitSignal(t, started, "recorder start")

	cleanupTicks <- time.Unix(1_800_000_000, 0)
	awaitSignal(t, tickHandled, "disabled cleanup tick")
	if calls := store.cleanupCallCount(); calls != 0 {
		t.Fatalf("cleanup calls with retention disabled = %d", calls)
	}
}

func TestRecorderIgnoresMissingStableIDsAndPersistsMissingUsage(t *testing.T) {
	store := newFakeRecordStore()
	recorder := newRecorder(store, 0, nil, recorderSettings{queueCapacity: 4, batchSize: 1})
	t.Cleanup(func() { closeRecorder(t, recorder) })

	missingClient := recordEvent("missing-client")
	missingClient.ClientID = 0
	reserveAndCompleteResponse(t, recorder, missingClient)
	missingModel := recordEvent("missing-model")
	missingModel.ModelPoolID = 0
	reserveAndCompleteResponse(t, recorder, missingModel)
	valid := recordEvent("unmetered")
	valid.Usage = nil
	reserveAndCompleteResponse(t, recorder, valid)

	batch := awaitBatch(t, store)
	if len(batch) != 1 || batch[0].RequestID != "unmetered" {
		t.Fatalf("persisted batch = %+v", batch)
	}
	if batch[0].UsageAvailable || batch[0].InputTokens != nil || batch[0].OutputTokens != nil || batch[0].CacheReadTokens != nil {
		t.Fatalf("unmetered row has usage values: %+v", batch[0])
	}
}

func TestRecorderCompleteAndCloseAreSafeConcurrently(t *testing.T) {
	store := newFakeRecordStore()
	recorder := newRecorder(store, 0, nil, recorderSettings{queueCapacity: 8, batchSize: 4})
	start := make(chan struct{})
	var callers sync.WaitGroup
	for i := 0; i < 64; i++ {
		callers.Add(1)
		go func(requestID string) {
			defer callers.Done()
			<-start
			event := recordEvent(requestID)
			reservation, _, reserved := recorder.ReserveResponseComplete(context.Background(), event.RequestID)
			if !reserved {
				return
			}
			reservation.StageResponseComplete(event)
			recorder.ResponseComplete(reservation)
		}("concurrent-request-" + strconv.Itoa(i))
	}
	close(start)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := recorder.Close(ctx); err != nil {
		t.Fatalf("Close() error = %v", err)
	}
	callers.Wait()
}

func TestRecorderKeepsOnePendingRecordAndEnqueuesResponseOnce(t *testing.T) {
	store := newFakeRecordStore()
	recorder := newRecorder(store, 0, nil, recorderSettings{queueCapacity: 2, batchSize: 1})
	t.Cleanup(func() { closeRecorder(t, recorder) })
	event := recordEvent("same-request")
	reservation, _, reserved := recorder.ReserveResponseComplete(context.Background(), event.RequestID)
	if !reserved {
		t.Fatal("reservation was refused")
	}

	reservation.StageResponseComplete(event)
	reservation.StageResponseComplete(event)
	recorder.ResponseComplete(reservation)
	recorder.ResponseComplete(reservation)
	batch := awaitBatch(t, store)
	if got := requestIDs(batch); !reflect.DeepEqual(got, []string{"same-request"}) {
		t.Fatalf("enqueued request IDs = %v", got)
	}
	select {
	case duplicate := <-store.batchCalls:
		t.Fatalf("duplicate response completion enqueued %+v", duplicate)
	default:
	}
}

func TestRecorderCloseReturnsAtDeadlineWhileNonCooperativeStoreFinishesLater(t *testing.T) {
	releaseInsert := make(chan struct{})
	store := newFakeRecordStore()
	store.insertBlock = releaseInsert
	store.ignoreInsertContext = true
	recorder := newRecorder(store, 0, nil, recorderSettings{queueCapacity: 1, batchSize: 1})
	reserveAndCompleteResponse(t, recorder, recordEvent("blocked-store"))
	awaitSignal(t, store.insertStarted, "non-cooperative insert start")

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	returned := make(chan error, 1)
	go func() { returned <- recorder.Close(ctx) }()
	select {
	case err := <-returned:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Close() error = %v, want deadline exceeded", err)
		}
	case <-time.After(200 * time.Millisecond):
		close(releaseInsert)
		t.Fatal("Close() waited for a non-cooperative store beyond its deadline")
	}
	select {
	case <-recorder.Done():
		t.Fatal("recorder worker finished while store remained blocked")
	default:
	}
	close(releaseInsert)
	awaitSignal(t, recorder.Done(), "recorder worker completion")
}

func recordEvent(requestID string) gateway.RequestEvent {
	cacheRead := int64(3)
	return gateway.RequestEvent{
		OccurredAt:      time.UnixMilli(1_725_000_000_456).UTC(),
		RequestID:       requestID,
		ParentRequestID: "parent-id",
		ClientID:        17,
		ModelPoolID:     23,
		Client:          "client-name",
		Model:           "model-name",
		Backend:         "gpu-a",
		Status:          200,
		Duration:        340 * time.Millisecond,
		TTFT:            125 * time.Millisecond,
		RetryCount:      2,
		Disconnect:      true,
		Usage: &domain.TokenUsage{
			InputTokens: 7, OutputTokens: 5, CacheReadTokens: &cacheRead,
		},
	}
}

func completeResponse(recorder *Recorder, reservation gateway.ResponseCompleteReservation, event gateway.RequestEvent) {
	reservation.StageResponseComplete(event)
	recorder.ResponseComplete(reservation)
}

func reserveAndCompleteResponse(t *testing.T, recorder *Recorder, event gateway.RequestEvent) {
	t.Helper()
	reservation, _, reserved := recorder.ReserveResponseComplete(context.Background(), event.RequestID)
	if !reserved {
		t.Fatalf("ReserveResponseComplete(%q) refused", event.RequestID)
	}
	completeResponse(recorder, reservation, event)
}

func requestIDs(records []RequestRecord) []string {
	ids := make([]string, len(records))
	for i := range records {
		ids[i] = records[i].RequestID
	}
	return ids
}

func closeRecorder(t *testing.T, recorder *Recorder) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := recorder.Close(ctx); err != nil {
		t.Fatalf("Close() error = %v", err)
	}
}

func awaitBatch(t *testing.T, store *fakeRecordStore) []RequestRecord {
	t.Helper()
	select {
	case batch := <-store.batchCalls:
		return batch
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for usage batch")
		return nil
	}
}

func awaitCleanup(t *testing.T, store *fakeRecordStore) time.Time {
	t.Helper()
	select {
	case cutoff := <-store.cleanupCalls:
		return cutoff
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for retention cleanup")
		return time.Time{}
	}
}

func awaitSignal(t *testing.T, signal <-chan struct{}, description string) {
	t.Helper()
	select {
	case <-signal:
	case <-time.After(time.Second):
		t.Fatalf("timed out waiting for %s", description)
	}
}

type fakeRecordStore struct {
	mu                  sync.Mutex
	insertCalls         int
	insertErrors        map[int]error
	insertBlock         <-chan struct{}
	ignoreInsertContext bool
	insertStarted       chan struct{}
	batchCalls          chan []RequestRecord
	cleanupCalls        chan time.Time
	cleanupBlock        <-chan struct{}
	cleanupErrors       map[int]error
	cleanupCount        int
}

func newFakeRecordStore() *fakeRecordStore {
	return &fakeRecordStore{
		insertErrors:  make(map[int]error),
		insertStarted: make(chan struct{}, 16),
		batchCalls:    make(chan []RequestRecord, 16),
		cleanupCalls:  make(chan time.Time, 16),
		cleanupErrors: make(map[int]error),
	}
}

func (s *fakeRecordStore) InsertUsageBatch(ctx context.Context, records []RequestRecord) error {
	s.mu.Lock()
	s.insertCalls++
	call := s.insertCalls
	err := s.insertErrors[call]
	s.mu.Unlock()

	batch := append([]RequestRecord(nil), records...)
	s.batchCalls <- batch
	s.insertStarted <- struct{}{}
	if s.insertBlock != nil {
		if s.ignoreInsertContext {
			<-s.insertBlock
			return err
		}
		select {
		case <-s.insertBlock:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return err
}

func (s *fakeRecordStore) DeleteUsageBefore(ctx context.Context, cutoff time.Time) (int64, error) {
	s.mu.Lock()
	s.cleanupCount++
	call := s.cleanupCount
	err := s.cleanupErrors[call]
	s.mu.Unlock()
	s.cleanupCalls <- cutoff
	if s.cleanupBlock != nil {
		select {
		case <-s.cleanupBlock:
		case <-ctx.Done():
			return 0, ctx.Err()
		}
	}
	return 0, err
}

func (s *fakeRecordStore) cleanupCallCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.cleanupCount
}
