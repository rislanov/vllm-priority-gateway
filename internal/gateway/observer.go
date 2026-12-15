package gateway

import (
	"context"
	"time"

	"github.com/rislanov/vllm-priority-gateway/internal/coordination"
	"github.com/rislanov/vllm-priority-gateway/internal/domain"
)

// DecisionReason is a bounded, gateway-owned classification of the terminal
// decision. It is deliberately separate from the public API error code.
type DecisionReason string

const (
	DecisionPoolWaitingLimit         DecisionReason = "pool_waiting_limit"
	DecisionPoolInflightLimit        DecisionReason = "pool_inflight_limit"
	DecisionPoolPriorityReserve      DecisionReason = "pool_priority_reserve"
	DecisionTokenBudgetExhausted     DecisionReason = "token_budget_exhausted"
	DecisionTokenPolicyTransition    DecisionReason = "token_policy_transition"
	DecisionPriorityConcurrencyLimit DecisionReason = "priority_concurrency_limit"
	DecisionPoolUnavailable          DecisionReason = "pool_unavailable"
	DecisionNoEligibleBackend        DecisionReason = "no_eligible_backend"
	DecisionGatewayBackpressure      DecisionReason = "gateway_backpressure"
	DecisionModelNotAllowed          DecisionReason = "model_not_allowed"
	DecisionInvalidRequest           DecisionReason = "invalid_request"
	DecisionInvalidAPIKey            DecisionReason = "invalid_api_key"
	DecisionUpstreamFailure          DecisionReason = "upstream_failure"
)

// QueueOutcome identifies how gateway admission ended for a request.
type QueueOutcome string

const (
	QueueSelected QueueOutcome = "selected"
	QueueRejected QueueOutcome = "rejected"
)

// InflightEvent contains the bounded dimensions used by inflight gauges.
type InflightEvent struct {
	Client        string
	Model         string
	Backend       string
	PriorityClass domain.PriorityClass
}

// TokenAdmissionEvent contains bounded metadata for inference admission.
type TokenAdmissionEvent struct {
	Enabled, Attempted, Estimated bool
	Mode                          EstimationMode
	EstimatorKind                 string
	InputEstimate, ReservedTokens int64
	PreflightDuration             time.Duration
	BudgetScope                   coordination.AdmissionScope
}

// RequestEvent describes one completed public inference request. It must never
// contain credentials, prompts, generated content, or raw request bodies.
type RequestEvent struct {
	OccurredAt        time.Time
	RequestID         string
	ParentRequestID   string
	ClientID          int64
	ModelPoolID       int64
	Client            string
	Model             string
	Backend           string
	PriorityClass     domain.PriorityClass
	VLLMPriority      int
	PoolState         domain.PoolState
	BackendPressure   float64
	Status            int
	Reason            string
	DecisionReason    DecisionReason
	QueueWait         time.Duration
	QueueOutcome      QueueOutcome
	Duration          time.Duration
	TTFT              time.Duration
	Disconnect        bool
	RetryCount        int
	Usage             *domain.TokenUsage
	UsageParseFailure string
	UsageDiagnostic   string
	SoftTPMExpected   bool
	UpstreamFailure   string
	TokenAdmission    TokenAdmissionEvent
}

// Observer receives synchronous request-lifecycle events. Implementations
// should be lightweight and safe for concurrent use.
type Observer interface {
	ClientInflight(InflightEvent, int)
	BackendInflight(InflightEvent, int)
	Complete(RequestEvent)
}

// CoordinationEmergencyObserver receives bounded emergency-admission outcomes.
type CoordinationEmergencyObserver interface {
	CoordinationEmergency(domain.PriorityClass, bool)
}

// ResponseCompleteReservation is an opaque, in-memory lifecycle handle. The
// gateway stages the enriched event through the handle for this lifecycle;
// it must never be added to durable records, API responses, logs, or metrics.
type ResponseCompleteReservation interface {
	StageResponseComplete(RequestEvent)
}

// ResponseCompleteObserver receives a terminal signal for the exact reserved
// lifecycle after the handler or proxy finishes writing. It runs before
// ServeHTTP returns, so implementations must not wait for response-finalization
// capacity here.
type ResponseCompleteObserver interface {
	ResponseComplete(ResponseCompleteReservation)
}

// ResponseCompleteReserver applies cancellable backpressure before response
// generation. Every capable observer also accepts terminal completion. A
// successful reservation returns an opaque handle plus an idempotent rollback
// that releases only that reservation if the aggregate lifecycle cannot proceed.
type ResponseCompleteReserver interface {
	ResponseCompleteObserver
	ReserveResponseComplete(ctx context.Context, requestID string) (reservation ResponseCompleteReservation, rollback func(), ok bool)
}
