package analytics

import (
	"context"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/rislanov/vllm-priority-gateway/internal/gateway"
)

const (
	recorderQueueCapacity  = 1024
	recorderBatchSize      = 64
	recorderFlushInterval  = 250 * time.Millisecond
	recorderWriteTimeout   = 5 * time.Second
	retentionCheckInterval = time.Hour
)

// RetentionPolicy describes the limits for one store's cleanup pass.
// A zero BatchSize means only an empty result signals completion.
type RetentionPolicy struct {
	BatchSize int64
	Budget    time.Duration
	Pause     time.Duration
}

// RecordStore is the recorder's narrow durable-storage dependency.
type RecordStore interface {
	InsertUsageBatch(context.Context, []RequestRecord) error
	DeleteUsageBefore(context.Context, time.Time) (int64, error)
}

// Recorder persists completed request metadata from a bounded asynchronous
// queue. It implements gateway.Observer; inflight events are intentionally no-ops.
type Recorder struct {
	store     RecordStore
	retention time.Duration
	onFailure func()
	logger    *slog.Logger
	settings  recorderSettings

	ctx    context.Context
	cancel context.CancelFunc
	events chan RequestRecord

	done chan struct{}

	mu        sync.Mutex
	accepting bool

	closeOnce                 sync.Once
	lastErr                   error
	queueFull, closed, failed atomic.Uint64
	writerHealthy             atomic.Bool
	cleanupHealthy            atomic.Bool
}

type recorderSettings struct {
	queueCapacity int
	batchSize     int
	flush         <-chan time.Time
	cleanup       <-chan time.Time
	now           func() time.Time
	logger        *slog.Logger
	stopTimers    func()

	afterDequeue     func()
	onStart          func()
	afterCleanupTick func()
}

// Pointer identity, rather than request ID alone, owns staging and terminal
// completion. The handle is process-local and never enters a durable record.
type completionReservation struct {
	recorder  *Recorder
	requestID string
	self      *completionReservation
	terminal  bool
	staged    *RequestRecord
}

// NewRecorder starts independent writer and retention-cleanup workers.
func NewRecorder(store RecordStore, retention time.Duration, onFailure func(), logger *slog.Logger) *Recorder {
	flushTicker := time.NewTicker(recorderFlushInterval)
	var cleanupTicker *time.Ticker
	var cleanup <-chan time.Time
	if retention > 0 {
		cleanupTicker = time.NewTicker(retentionCheckInterval)
		cleanup = cleanupTicker.C
	}
	stopTimers := func() {
		flushTicker.Stop()
		if cleanupTicker != nil {
			cleanupTicker.Stop()
		}
	}
	return newRecorder(store, retention, onFailure, recorderSettings{
		queueCapacity: recorderQueueCapacity,
		batchSize:     recorderBatchSize,
		flush:         flushTicker.C,
		cleanup:       cleanup,
		now:           time.Now,
		logger:        logger,
		stopTimers:    stopTimers,
	})
}

func newRecorder(store RecordStore, retention time.Duration, onFailure func(), settings recorderSettings) *Recorder {
	if settings.queueCapacity <= 0 {
		settings.queueCapacity = recorderQueueCapacity
	}
	if settings.batchSize <= 0 {
		settings.batchSize = recorderBatchSize
	}
	if settings.now == nil {
		settings.now = time.Now
	}
	if settings.logger == nil {
		settings.logger = slog.Default()
	}
	ctx, cancel := context.WithCancel(context.Background())
	recorder := &Recorder{
		store: store, retention: retention, onFailure: onFailure, logger: settings.logger, settings: settings,
		ctx: ctx, cancel: cancel, events: make(chan RequestRecord, settings.queueCapacity),
		done:      make(chan struct{}),
		accepting: true,
	}
	recorder.writerHealthy.Store(true)
	recorder.cleanupHealthy.Store(true)
	go recorder.run()
	return recorder
}

func (*Recorder) ClientInflight(gateway.InflightEvent, int)  {}
func (*Recorder) BackendInflight(gateway.InflightEvent, int) {}

// RecorderSnapshot contains local process totals and current queue occupancy.
type RecorderSnapshot struct {
	QueueFull, Closed, Failed uint64
	Depth, Capacity           int
}

func (r *Recorder) Snapshot() RecorderSnapshot {
	return RecorderSnapshot{QueueFull: r.queueFull.Load(), Closed: r.closed.Load(), Failed: r.failed.Load(), Depth: len(r.events), Capacity: cap(r.events)}
}

// ReserveResponseComplete creates a handle independent of writer capacity.
func (r *Recorder) ReserveResponseComplete(ctx context.Context, id string) (gateway.ResponseCompleteReservation, func(), bool) {
	if id == "" || ctx.Err() != nil {
		return nil, nil, false
	}
	h := &completionReservation{recorder: r, requestID: id}
	h.self = h
	return h, func() { r.mu.Lock(); h.terminal = true; h.staged = nil; r.mu.Unlock() }, true
}

func (*Recorder) Complete(gateway.RequestEvent) {}

func (h *completionReservation) StageResponseComplete(e gateway.RequestEvent) {
	if h == nil || h.self != h || h.recorder == nil || e.RequestID != h.requestID || e.ClientID <= 0 || e.ModelPoolID <= 0 {
		return
	}
	record := requestRecord(e)
	h.recorder.mu.Lock()
	defer h.recorder.mu.Unlock()
	if !h.terminal && h.staged == nil {
		h.staged = &record
	}
}

func (r *Recorder) ResponseComplete(handle gateway.ResponseCompleteReservation) {
	h, ok := handle.(*completionReservation)
	if !ok || h == nil || h.self != h || h.recorder != r {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if h.terminal {
		return
	}
	h.terminal = true
	record := h.staged
	h.staged = nil
	if record == nil {
		return
	}
	if !r.accepting {
		r.closed.Add(1)
		return
	}
	select {
	case r.events <- *record:
	default:
		r.queueFull.Add(1)
	}
}

// Close stops intake, drains only queued records, and waits for the final batch.
// When ctx expires it cancels in-progress storage calls and returns ctx.Err().
func (r *Recorder) Close(ctx context.Context) error {
	r.closeOnce.Do(func() {
		r.mu.Lock()
		r.accepting = false
		close(r.events)
		r.mu.Unlock()
	})

	select {
	case <-r.done:
		return r.lastErr
	case <-ctx.Done():
		r.cancel()
		return ctx.Err()
	}
}

// Done is closed after the writer exits and can no longer access its store.
func (r *Recorder) Done() <-chan struct{} {
	return r.done
}

// Healthy reports whether the recorder's most recent storage operation
// succeeded. Readiness also pings the analytics pool, so this captures worker
// failures that a connection-only check cannot see.
func (r *Recorder) Healthy() bool {
	return r.writerHealthy.Load() && r.cleanupHealthy.Load()
}

func (r *Recorder) run() {
	cleanupDone := make(chan struct{})
	go r.runCleanup(cleanupDone)
	defer func() {
		r.cancel()
		<-cleanupDone
		close(r.done)
	}()
	if r.settings.stopTimers != nil {
		defer r.settings.stopTimers()
	}
	if r.settings.onStart != nil {
		r.settings.onStart()
	}

	batch := make([]RequestRecord, 0, r.settings.batchSize)
	for {
		select {
		case record, ok := <-r.events:
			if !ok {
				r.flush(batch)
				return
			}
			batch = append(batch, record)

			if r.settings.afterDequeue != nil {
				r.settings.afterDequeue()
			}
			if len(batch) >= r.settings.batchSize {
				r.flush(batch)
				batch = batch[:0]
			}
		case <-r.settings.flush:
			if len(batch) > 0 {
				r.flush(batch)
				batch = batch[:0]
			}
		}
	}
}

func (r *Recorder) runCleanup(done chan<- struct{}) {
	defer close(done)
	lastCleanup := time.Time{}
	if r.retention > 0 {
		lastCleanup = r.settings.now()
		r.cleanup(lastCleanup)
	}
	for {
		select {
		case <-r.ctx.Done():
			return
		case <-r.settings.cleanup:
			at := r.settings.now()
			if r.retention > 0 && (lastCleanup.IsZero() || at.Sub(lastCleanup) >= retentionCheckInterval) {
				lastCleanup = at
				r.cleanup(at)
			}
			if r.settings.afterCleanupTick != nil {
				r.settings.afterCleanupTick()
			}
		}
	}
}

func (r *Recorder) flush(records []RequestRecord) {
	if len(records) == 0 {
		return
	}
	batch := append([]RequestRecord(nil), records...)
	// Storage may wait on a remote connection or a database lock indefinitely.
	// Bound that wait so the writer keeps draining the completed record
	// queue even while PostgreSQL is unavailable.
	ctx, cancel := context.WithTimeout(r.ctx, recorderWriteTimeout)
	defer cancel()
	if err := r.store.InsertUsageBatch(ctx, batch); err != nil {
		r.failed.Add(uint64(len(batch)))
		r.writerHealthy.Store(false)
		r.lastErr = err
		if r.onFailure != nil {
			for range batch {
				r.onFailure()
			}
		}
		r.logger.Error("usage batch persistence failed",
			"count", len(batch),
			"firstRequestId", batch[0].RequestID,
			"lastRequestId", batch[len(batch)-1].RequestID,
			"error", err,
		)
		return
	}
	r.writerHealthy.Store(true)
}

func (r *Recorder) cleanup(at time.Time) {
	policy := RetentionPolicy{Budget: 5 * time.Second}
	if store, ok := r.store.(interface{ UsageRetentionPolicy() RetentionPolicy }); ok {
		policy = store.UsageRetentionPolicy()
	}
	cutoff := at.Add(-r.retention).UTC()
	ctx, cancel := context.WithTimeout(r.ctx, policy.Budget)
	defer cancel()
	for ctx.Err() == nil {
		deleted, err := r.store.DeleteUsageBefore(ctx, cutoff)
		if ctx.Err() == context.DeadlineExceeded {
			break
		}
		if err != nil {
			r.cleanupHealthy.Store(false)
			if r.ctx.Err() == nil {
				r.logger.Error("usage retention cleanup failed", "cutoff", cutoff, "error", err)
			}
			return
		}
		r.cleanupHealthy.Store(true)
		if deleted == 0 || deleted < policy.BatchSize {
			return
		}
		if policy.Pause > 0 {
			select {
			case <-ctx.Done():
			case <-time.After(policy.Pause):
			}
		}
	}
	if ctx.Err() == context.DeadlineExceeded {
		r.logger.Warn("usage retention cleanup time budget exhausted", "cutoff", cutoff, "budget", policy.Budget)
	}
}

func requestRecord(event gateway.RequestEvent) RequestRecord {
	record := RequestRecord{
		OccurredAt:      event.OccurredAt.UTC(),
		RequestID:       event.RequestID,
		ParentRequestID: event.ParentRequestID,
		ClientID:        event.ClientID,
		ClientName:      event.Client,
		ModelPoolID:     event.ModelPoolID,
		ModelName:       event.Model,
		BackendName:     event.Backend,
		HTTPStatus:      event.Status,
		DurationMS:      event.Duration.Milliseconds(),
		RetryCount:      event.RetryCount,
		Disconnected:    event.Disconnect,
	}
	if event.TTFT > 0 {
		ttft := event.TTFT.Milliseconds()
		record.TTFTMS = &ttft
	}
	if event.Usage != nil {
		record.UsageAvailable = true
		input, output := event.Usage.InputTokens, event.Usage.OutputTokens
		record.InputTokens, record.OutputTokens = &input, &output
		if event.Usage.CacheReadTokens != nil {
			cacheRead := *event.Usage.CacheReadTokens
			record.CacheReadTokens = &cacheRead
		}
	}
	return record
}
