package observability

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/rislanov/vllm-priority-gateway/internal/coordination"
	"github.com/rislanov/vllm-priority-gateway/internal/domain"
	"github.com/rislanov/vllm-priority-gateway/internal/gateway"
)

// Logger writes one safe structured record for each completed public request.
type Logger struct {
	logger *slog.Logger
}

func NewLogger(logger *slog.Logger) *Logger {
	if logger == nil {
		logger = slog.Default()
	}
	return &Logger{logger: logger}
}

func (*Logger) ClientInflight(gateway.InflightEvent, int)  {}
func (*Logger) BackendInflight(gateway.InflightEvent, int) {}

func (l *Logger) Complete(event gateway.RequestEvent) {
	attributes := []slog.Attr{
		slog.String("requestId", event.RequestID),
		slog.String("parentRequestId", event.ParentRequestID),
		slog.String("client", event.Client),
		slog.String("model", event.Model),
		slog.String("backend", event.Backend),
		slog.String("priorityClass", string(event.PriorityClass)),
		slog.Int("priority", event.VLLMPriority),
		slog.String("poolState", string(event.PoolState)),
		slog.Float64("backendPressure", event.BackendPressure),
		slog.Int("status", event.Status),
		slog.String("reason", event.Reason),
		slog.String("upstreamFailure", event.UpstreamFailure),
		slog.String("decisionReason", string(event.DecisionReason)),
		slog.String("queueOutcome", string(event.QueueOutcome)),
		slog.Float64("queueWaitMs", float64(event.QueueWait.Microseconds())/1000),
		slog.Int64("durationMs", event.Duration.Milliseconds()),
		slog.Int64("ttftMs", event.TTFT.Milliseconds()),
		slog.Bool("disconnect", event.Disconnect),
		slog.Int("retryCount", event.RetryCount),
	}
	if event.UsageDiagnostic != "" {
		attributes = append(attributes, slog.String("usageDiagnostic", event.UsageDiagnostic), slog.Bool("usageAvailable", event.Usage != nil))
	}
	if token := event.TokenAdmission; token.Enabled {
		metadata := []any{slog.String("mode", string(token.Mode)), slog.Int64("preflightMs", token.PreflightDuration.Milliseconds())}
		if token.Estimated {
			metadata = append(metadata, slog.String("estimator", token.EstimatorKind), slog.Int64("estimatedInputTokens", token.InputEstimate))
		}
		if token.BudgetScope != "" {
			metadata = append(metadata, slog.String("budgetScope", string(token.BudgetScope)))
		}
		if token.ReservedTokens > 0 {
			known := validActualTokenUsage(event.Usage)
			metadata = append(metadata, slog.Int64("reservedTokens", token.ReservedTokens), slog.Bool("usageKnown", known))
			if known {
				metadata = append(metadata, slog.Int64("actualInputTokens", event.Usage.InputTokens), slog.Int64("actualOutputTokens", event.Usage.OutputTokens))
			}
		}
		attributes = append(attributes, slog.Group("tokenAdmission", metadata...))
	}
	l.logger.LogAttrs(context.Background(), slog.LevelInfo, "request completed", attributes...)
}

// CoordinationOperation records bounded coordination metadata without request,
// lease, permit, client, or API-key identifiers.
func (l *Logger) CoordinationOperation(backend, operation, outcome string, duration time.Duration, reason coordination.Reason) {
	l.logger.LogAttrs(context.Background(), slog.LevelDebug, "coordination operation",
		slog.String("backend", backend),
		slog.String("operation", operation),
		slog.String("outcome", outcome),
		slog.String("reason", string(reason)),
		slog.Int64("durationMs", duration.Milliseconds()),
	)
}

func (l *Logger) CoordinationRecoveryTransition(from, to coordination.RecoveryState) {
	l.logger.LogAttrs(context.Background(), slog.LevelWarn, "coordination recovery transition",
		slog.String("backend", "postgres"),
		slog.String("from", string(from)),
		slog.String("to", string(to)),
	)
}

type coordinationObservers struct {
	values []coordination.OperationObserver
}

// CoordinationMulti combines bounded coordination observers in declaration order.
func CoordinationMulti(values ...coordination.OperationObserver) coordination.OperationObserver {
	combined := make([]coordination.OperationObserver, 0, len(values))
	for _, observer := range values {
		if observer != nil {
			combined = append(combined, observer)
		}
	}
	return &coordinationObservers{values: combined}
}

func (o *coordinationObservers) CoordinationOperation(backend, operation, outcome string, duration time.Duration, reason coordination.Reason) {
	for _, observer := range o.values {
		observer.CoordinationOperation(backend, operation, outcome, duration, reason)
	}
}

type observers struct {
	values []gateway.Observer
}

type reservedPeer struct {
	observer    gateway.ResponseCompleteObserver
	reservation gateway.ResponseCompleteReservation
	rollback    func()
	state       reservedPeerState
}

type reservedPeerState uint8

const (
	peerPending reservedPeerState = iota
	peerCompleting
	peerCompleted
	peerRolledBack
)

type responseCompleteReservation struct {
	owner        *observers
	mu           sync.Mutex
	peers        []reservedPeer
	stageStarted bool
	stageDone    chan struct{}
	staged       bool
	finished     bool
}

// Multi combines observers in declaration order and skips nil entries.
func Multi(values ...gateway.Observer) gateway.Observer {
	combined := make([]gateway.Observer, 0, len(values))
	for _, observer := range values {
		if observer != nil {
			combined = append(combined, observer)
		}
	}
	return &observers{values: combined}
}

func (o *observers) ClientInflight(event gateway.InflightEvent, delta int) {
	for _, observer := range o.values {
		observer.ClientInflight(event, delta)
	}
}

func (o *observers) BackendInflight(event gateway.InflightEvent, delta int) {
	for _, observer := range o.values {
		observer.BackendInflight(event, delta)
	}
}

func (o *observers) Complete(event gateway.RequestEvent) {
	for _, observer := range o.values {
		observer.Complete(event)
	}
}

func (o *observers) CoordinationEmergency(class domain.PriorityClass, admitted bool) {
	for _, observer := range o.values {
		if emergencyObserver, ok := observer.(gateway.CoordinationEmergencyObserver); ok {
			emergencyObserver.CoordinationEmergency(class, admitted)
		}
	}
}

func (o *observers) ResponseComplete(handle gateway.ResponseCompleteReservation) {
	reservation, ok := handle.(*responseCompleteReservation)
	if !ok || reservation.owner != o {
		return
	}
	reservation.complete()
}

func (o *observers) ReserveResponseComplete(
	ctx context.Context,
	requestID string,
) (gateway.ResponseCompleteReservation, func(), bool) {
	reservation := &responseCompleteReservation{owner: o, peers: make([]reservedPeer, 0, len(o.values))}
	defer func() {
		panicValue := recover()
		if panicValue == nil {
			return
		}
		reservation.rollbackAfterPanic()
		panic(panicValue)
	}()
	for _, observer := range o.values {
		reserver, ok := observer.(gateway.ResponseCompleteReserver)
		if !ok {
			continue
		}
		peerReservation, rollback, reserved := reserver.ReserveResponseComplete(ctx, requestID)
		if !reserved || peerReservation == nil {
			rollbacks := make([]func(), 0, len(reservation.peers)+1)
			if rollback != nil {
				rollbacks = append(rollbacks, rollback)
			}
			rollbacks = append(rollbacks, reservation.takeRollbackActions()...)
			if panicValue := invokeRollbackActions(rollbacks); panicValue != nil {
				panic(panicValue)
			}
			return nil, nil, false
		}
		if rollback == nil {
			rollback = func() {}
		}
		reservation.peers = append(reservation.peers, reservedPeer{
			observer: reserver, reservation: peerReservation, rollback: rollback,
		})
	}
	return reservation, reservation.rollback, true
}

func (r *responseCompleteReservation) StageResponseComplete(event gateway.RequestEvent) {
	r.mu.Lock()
	if r.stageStarted || r.finished {
		r.mu.Unlock()
		return
	}
	r.stageStarted = true
	r.stageDone = make(chan struct{})
	peers := append([]reservedPeer(nil), r.peers...)
	r.mu.Unlock()

	staged := false
	defer func() {
		r.mu.Lock()
		r.staged = staged
		close(r.stageDone)
		r.mu.Unlock()
	}()
	for _, peer := range peers {
		peer.reservation.StageResponseComplete(event)
	}
	staged = true
}

func (r *responseCompleteReservation) complete() {
	if !r.beginCompletion() {
		return
	}

	for index := range r.peers {
		r.mu.Lock()
		if r.peers[index].state != peerPending {
			r.mu.Unlock()
			continue
		}
		r.peers[index].state = peerCompleting
		peer := r.peers[index]
		r.mu.Unlock()

		panicValue := invokeResponseComplete(peer)
		if panicValue != nil {
			_ = invokeRollbackActions(r.takeRollbackActionsFrom(index))
			panic(panicValue)
		}

		r.mu.Lock()
		if r.peers[index].state == peerCompleting {
			r.peers[index].state = peerCompleted
		}
		r.mu.Unlock()
	}
}

func (r *responseCompleteReservation) beginCompletion() bool {
	r.mu.Lock()
	if r.finished {
		r.mu.Unlock()
		return false
	}
	if r.stageStarted {
		stageDone := r.stageDone
		r.mu.Unlock()
		<-stageDone

		r.mu.Lock()
		if r.finished || !r.staged {
			r.mu.Unlock()
			return false
		}
	}
	r.finished = true
	r.mu.Unlock()
	return true
}

func (r *responseCompleteReservation) rollback() {
	if panicValue := invokeRollbackActions(r.takeRollbackActions()); panicValue != nil {
		panic(panicValue)
	}
}

func (r *responseCompleteReservation) rollbackAfterPanic() {
	_ = invokeRollbackActions(r.takeRollbackActions())
}

func (r *responseCompleteReservation) takeRollbackActions() []func() {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.finished {
		return nil
	}
	r.finished = true
	return r.takeRollbackActionsLocked(0)
}

func (r *responseCompleteReservation) takeRollbackActionsFrom(start int) []func() {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.takeRollbackActionsLocked(start)
}

func (r *responseCompleteReservation) takeRollbackActionsLocked(start int) []func() {
	rollbacks := make([]func(), 0, len(r.peers)-start)
	for index := len(r.peers) - 1; index >= start; index-- {
		if r.peers[index].state != peerPending && r.peers[index].state != peerCompleting {
			continue
		}
		r.peers[index].state = peerRolledBack
		rollbacks = append(rollbacks, r.peers[index].rollback)
	}
	return rollbacks
}

func invokeResponseComplete(peer reservedPeer) (panicValue any) {
	defer func() { panicValue = recover() }()
	peer.observer.ResponseComplete(peer.reservation)
	return nil
}

func invokeRollbackActions(rollbacks []func()) (firstPanic any) {
	for _, rollback := range rollbacks {
		if panicValue := invokeRollback(rollback); panicValue != nil && firstPanic == nil {
			firstPanic = panicValue
		}
	}
	return firstPanic
}

func invokeRollback(rollback func()) (panicValue any) {
	defer func() { panicValue = recover() }()
	rollback()
	return nil
}
