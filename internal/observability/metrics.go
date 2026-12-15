package observability

import (
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/rislanov/vllm-priority-gateway/internal/analytics"
	"github.com/rislanov/vllm-priority-gateway/internal/coordination"
	"github.com/rislanov/vllm-priority-gateway/internal/domain"
	"github.com/rislanov/vllm-priority-gateway/internal/gateway"
)

// Metrics owns an isolated Prometheus registry and implements gateway.Observer.
type Metrics struct {
	headerTimeouts         *prometheus.CounterVec
	headerRetries          *prometheus.CounterVec
	tokenAdmission         tokenAdmissionMetrics
	registry               *prometheus.Registry
	requests               *prometheus.CounterVec
	requestsInflight       *prometheus.GaugeVec
	rejected               *prometheus.CounterVec
	clientInflight         *prometheus.GaugeVec
	backendInflight        *prometheus.GaugeVec
	backendSelected        *prometheus.CounterVec
	backendPressure        *prometheus.GaugeVec
	backendRunning         *prometheus.GaugeVec
	backendWaiting         *prometheus.GaugeVec
	backendKV              *prometheus.GaugeVec
	backendCircuitState    *prometheus.GaugeVec
	backendCircuitFailures *prometheus.GaugeVec
	poolGatewayInflight    *prometheus.GaugeVec
	poolWaiting            *prometheus.GaugeVec
	poolAvailableBackends  *prometheus.GaugeVec
	poolPressure           *prometheus.GaugeVec
	poolState              *prometheus.GaugeVec
	duration               *prometheus.HistogramVec
	queueWait              *prometheus.HistogramVec
	ttft                   *prometheus.HistogramVec
	disconnects            *prometheus.CounterVec
	backendFailures        *prometheus.CounterVec
	retries                *prometheus.CounterVec
	inputTokens            *prometheus.CounterVec
	outputTokens           *prometheus.CounterVec
	cacheReadTokens        *prometheus.CounterVec
	usageParseFails        *prometheus.CounterVec
	usageEncodingFail      prometheus.Counter
	usagePersistFail       prometheus.Counter
	coordinationOperations *prometheus.CounterVec
	coordinationDecisions  *prometheus.CounterVec
	coordinationLatency    *prometheus.HistogramVec
	postgresPool           *prometheus.GaugeVec
	postgresPoolFailures   *prometheus.CounterVec
	configReconnects       prometheus.Counter
	configPollAge          prometheus.GaugeFunc
	lastConfigPoll         atomic.Int64
	activeLeases           prometheus.Gauge
	localLeaseHandles      prometheus.Gauge
	renewFailures          prometheus.Counter
	lostLeases             prometheus.Counter
	pendingCompletions     prometheus.Gauge
	droppedCompletions     prometheus.Counter
	emergency              *prometheus.CounterVec
	rateRejections         *prometheus.CounterVec
	missingUsage           prometheus.Counter
	circuitCacheAge        prometheus.Gauge
	circuitRefreshFailures prometheus.Counter
	circuitReplayBacklog   prometheus.Gauge
	circuitReplayDropped   *prometheus.CounterVec
	compatibleReplicas     prometheus.Gauge
	runtimeMu              sync.Mutex
	runtimeTopologyKnown   bool
	knownPoolLabels        map[string]struct{}
	postgresPoolCanceled   map[string]int64
	knownBackendLabels     map[backendMetricLabels]struct{}
	knownRequestLabels     map[requestMetricLabels]struct{}
	knownClientLabels      map[clientMetricLabels]struct{}
	observedBackendLabels  map[backendMetricLabels]struct{}
	observedRequestLabels  map[requestMetricLabels]struct{}
	observedClientLabels   map[clientMetricLabels]struct{}
	backendInflightValues  map[backendMetricLabels]int
	requestInflightValues  map[requestMetricLabels]int
	clientInflightValues   map[clientMetricLabels]int
}

type backendMetricLabels struct {
	model   string
	backend string
}

type requestMetricLabels struct {
	model    string
	priority string
}

type clientMetricLabels struct {
	client   string
	model    string
	priority string
}

type runtimeLabelSets struct {
	pools    map[string]struct{}
	backends map[backendMetricLabels]struct{}
	requests map[requestMetricLabels]struct{}
	clients  map[clientMetricLabels]struct{}
}

// PoolRuntimeMetric is one current-topology pool runtime sample.
type PoolRuntimeMetric struct {
	Model   string
	Runtime domain.PoolRuntime
}

// BackendRuntimeMetric is one current-topology backend runtime sample.
type BackendRuntimeMetric struct {
	Model   string
	Backend string
	Runtime domain.BackendRuntime
}

// InflightRuntimeLabels is one enabled client/model/priority admission label combination.
type InflightRuntimeLabels struct {
	Client        string
	Model         string
	PriorityClass domain.PriorityClass
}

func NewMetrics() *Metrics {
	m := &Metrics{
		registry:              prometheus.NewRegistry(),
		knownPoolLabels:       make(map[string]struct{}),
		postgresPoolCanceled:  make(map[string]int64),
		knownBackendLabels:    make(map[backendMetricLabels]struct{}),
		knownRequestLabels:    make(map[requestMetricLabels]struct{}),
		knownClientLabels:     make(map[clientMetricLabels]struct{}),
		observedBackendLabels: make(map[backendMetricLabels]struct{}),
		observedRequestLabels: make(map[requestMetricLabels]struct{}),
		observedClientLabels:  make(map[clientMetricLabels]struct{}),
		backendInflightValues: make(map[backendMetricLabels]int),
		requestInflightValues: make(map[requestMetricLabels]int),
		clientInflightValues:  make(map[clientMetricLabels]int),
	}
	m.requests = prometheus.NewCounterVec(prometheus.CounterOpts{Name: "llmgw_requests_total", Help: "Completed public inference requests."}, []string{"client", "model", "priority_class", "status_class"})
	m.requestsInflight = prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "llmgw_requests_inflight", Help: "Public inference requests admitted and currently in flight."}, []string{"model", "priority_class"})
	m.rejected = prometheus.NewCounterVec(prometheus.CounterOpts{Name: "llmgw_requests_rejected_total", Help: "Requests rejected by the gateway."}, []string{"client", "model", "priority_class", "reason"})
	m.clientInflight = prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "llmgw_client_inflight", Help: "Admitted requests currently in flight by client."}, []string{"client", "model", "priority_class"})
	m.backendInflight = prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "llmgw_backend_requests_inflight", Help: "Gateway requests currently assigned to a backend."}, []string{"model", "backend"})
	m.backendSelected = prometheus.NewCounterVec(prometheus.CounterOpts{Name: "llmgw_backend_selected_total", Help: "Backend leases selected by the gateway, including retries."}, []string{"model", "backend"})
	m.backendPressure = prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "llmgw_backend_pressure", Help: "Smoothed backend pressure."}, []string{"model", "backend"})
	m.backendRunning = prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "llmgw_backend_running_requests", Help: "Running requests reported by vLLM."}, []string{"model", "backend"})
	m.backendWaiting = prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "llmgw_backend_waiting_requests", Help: "Waiting requests reported by vLLM."}, []string{"model", "backend"})
	m.backendKV = prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "llmgw_backend_kv_cache_usage", Help: "KV cache utilization reported by vLLM."}, []string{"model", "backend"})
	m.backendCircuitState = prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "llmgw_backend_circuit_state", Help: "Backend circuit state (unmanaged/unknown=-1, closed=0, open=1, half_open=2)."}, []string{"model", "backend"})
	m.backendCircuitFailures = prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "llmgw_backend_circuit_failures", Help: "Qualifying failures retained by the backend circuit."}, []string{"model", "backend"})
	m.poolGatewayInflight = prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "llmgw_pool_gateway_inflight", Help: "Gateway requests currently holding a pool lease."}, []string{"model"})
	m.poolWaiting = prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "llmgw_pool_waiting_requests", Help: "Aggregate waiting requests reported by healthy, metrics-fresh, non-draining pool backends."}, []string{"model"})
	m.poolAvailableBackends = prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "llmgw_pool_available_backends", Help: "Backends currently available to accept inference traffic."}, []string{"model"})
	m.poolPressure = prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "llmgw_pool_pressure", Help: "Best eligible backend pressure used for pool admission."}, []string{"model"})
	m.poolState = prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "llmgw_pool_state", Help: "One-hot gateway pool admission state."}, []string{"model", "state"})
	m.duration = prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: "llmgw_request_duration_seconds", Help: "End-to-end public request duration.", Buckets: prometheus.DefBuckets}, []string{"model", "backend", "priority_class", "status_class"})
	m.queueWait = prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: "llmgw_queue_wait_seconds", Help: "Gateway admission-to-selection or admission-to-rejection time.", Buckets: prometheus.DefBuckets}, []string{"model", "priority_class", "outcome"})
	m.ttft = prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: "llmgw_ttft_seconds", Help: "Time to first upstream response byte.", Buckets: prometheus.DefBuckets}, []string{"model", "backend", "priority_class"})
	m.disconnects = prometheus.NewCounterVec(prometheus.CounterOpts{Name: "llmgw_stream_disconnects_total", Help: "Streaming requests cancelled by a disconnected downstream."}, []string{"model", "backend", "priority_class"})
	m.backendFailures = prometheus.NewCounterVec(prometheus.CounterOpts{Name: "llmgw_backend_failures_total", Help: "Requests that failed at a selected backend."}, []string{"model", "backend", "reason"})
	m.retries = prometheus.NewCounterVec(prometheus.CounterOpts{Name: "llmgw_retries_total", Help: "Transparent pre-response retries."}, []string{"model", "backend"})
	m.inputTokens = prometheus.NewCounterVec(prometheus.CounterOpts{Name: "llmgw_input_tokens_total", Help: "Input tokens reported by upstream inference responses."}, []string{"client", "model"})
	m.outputTokens = prometheus.NewCounterVec(prometheus.CounterOpts{Name: "llmgw_output_tokens_total", Help: "Output tokens reported by upstream inference responses."}, []string{"client", "model"})
	m.cacheReadTokens = prometheus.NewCounterVec(prometheus.CounterOpts{Name: "llmgw_cache_read_tokens_total", Help: "Cache-read tokens reported by upstream inference responses."}, []string{"client", "model"})
	m.usageParseFails = prometheus.NewCounterVec(prometheus.CounterOpts{Name: "llmgw_usage_parse_failures_total", Help: "Upstream usage metadata parse failures."}, []string{"format"})
	m.usageEncodingFail = prometheus.NewCounter(prometheus.CounterOpts{Name: "llmgw_usage_unsupported_encoding_total", Help: "Inference responses with unsupported content encoding."})
	m.usagePersistFail = prometheus.NewCounter(prometheus.CounterOpts{Name: "llmgw_usage_persistence_failures_total", Help: "Usage records that failed to persist."})
	m.coordinationOperations = prometheus.NewCounterVec(prometheus.CounterOpts{Name: "llmgw_coordination_operations_total", Help: "Bounded coordination operation outcomes."}, []string{"backend", "operation", "outcome"})
	m.coordinationDecisions = prometheus.NewCounterVec(prometheus.CounterOpts{Name: "llmgw_coordination_decisions_total", Help: "Typed coordination decisions by bounded reason."}, []string{"backend", "reason"})
	m.coordinationLatency = prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: "llmgw_coordination_operation_duration_seconds", Help: "Coordination operation latency.", Buckets: prometheus.DefBuckets}, []string{"backend", "operation", "outcome"})
	m.postgresPool = prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "llmgw_postgres_pool_connections", Help: "PostgreSQL connections by workload and state."}, []string{"workload", "state"})
	m.postgresPoolFailures = prometheus.NewCounterVec(prometheus.CounterOpts{Name: "llmgw_postgres_pool_acquisition_failures_total", Help: "Canceled or timed-out PostgreSQL pool acquisitions."}, []string{"workload"})
	m.configReconnects = prometheus.NewCounter(prometheus.CounterOpts{Name: "llmgw_config_notification_reconnects_total", Help: "Configuration LISTEN reconnects."})
	m.configPollAge = prometheus.NewGaugeFunc(prometheus.GaugeOpts{Name: "llmgw_config_revision_poll_age_seconds", Help: "Age of the last successful configuration revision poll."}, func() float64 {
		last := m.lastConfigPoll.Load()
		if last == 0 {
			return 0
		}
		return time.Since(time.Unix(0, last)).Seconds()
	})
	m.activeLeases = prometheus.NewGauge(prometheus.GaugeOpts{Name: "llmgw_coordination_active_leases", Help: "Active distributed admission leases."})
	m.localLeaseHandles = prometheus.NewGauge(prometheus.GaugeOpts{Name: "llmgw_coordination_local_lease_handles", Help: "Locally tracked admission lease handles."})
	m.renewFailures = prometheus.NewCounter(prometheus.CounterOpts{Name: "llmgw_coordination_renew_failures_total", Help: "Admission or probe renewal failures."})
	m.lostLeases = prometheus.NewCounter(prometheus.CounterOpts{Name: "llmgw_coordination_lost_leases_total", Help: "Leases reported lost during renewal or completion."})
	m.pendingCompletions = prometheus.NewGauge(prometheus.GaugeOpts{Name: "llmgw_coordination_pending_completions", Help: "Locally queued durable completions."})
	m.droppedCompletions = prometheus.NewCounter(prometheus.CounterOpts{Name: "llmgw_coordination_dropped_completions_total", Help: "Admission completions dropped because the local durable-completion backlog was full."})
	m.emergency = prometheus.NewCounterVec(prometheus.CounterOpts{Name: "llmgw_coordination_emergency_total", Help: "Emergency admission decisions."}, []string{"priority_class", "outcome"})
	m.rateRejections = prometheus.NewCounterVec(prometheus.CounterOpts{Name: "llmgw_coordination_rate_rejections_total", Help: "Distributed rate-limit rejections."}, []string{"kind"})
	m.missingUsage = prometheus.NewCounter(prometheus.CounterOpts{Name: "llmgw_coordination_missing_usage_total", Help: "Completed requests without token usage for soft TPM accounting."})
	m.circuitCacheAge = prometheus.NewGauge(prometheus.GaugeOpts{Name: "llmgw_coordination_circuit_cache_age_seconds", Help: "Age of the last successful distributed circuit refresh."})
	m.circuitRefreshFailures = prometheus.NewCounter(prometheus.CounterOpts{Name: "llmgw_coordination_circuit_refresh_failures_total", Help: "Distributed circuit refresh failures."})
	m.circuitReplayBacklog = prometheus.NewGauge(prometheus.GaugeOpts{Name: "llmgw_coordination_circuit_replay_backlog", Help: "Buffered circuit failures awaiting replay."})
	m.circuitReplayDropped = prometheus.NewCounterVec(prometheus.CounterOpts{Name: "llmgw_coordination_circuit_replay_dropped_total", Help: "Circuit replay events dropped because they expired or overflowed the bounded backlog."}, []string{"reason"})
	m.compatibleReplicas = prometheus.NewGauge(prometheus.GaugeOpts{Name: "llmgw_coordination_compatible_replicas", Help: "Active compatible PostgreSQL gateway replicas."})
	m.headerTimeouts = prometheus.NewCounterVec(prometheus.CounterOpts{Name: "llmgw_response_header_timeouts_total", Help: "Inference attempts that timed out waiting for headers."}, []string{"mode"})
	m.headerRetries = prometheus.NewCounterVec(prometheus.CounterOpts{Name: "llmgw_response_header_timeout_retries_total", Help: "Inference retries started after a header timeout."}, []string{"mode"})
	for _, mode := range []string{"streaming", "non_streaming"} {
		m.headerTimeouts.WithLabelValues(mode)
		m.headerRetries.WithLabelValues(mode)
	}
	m.registry.MustRegister(m.headerTimeouts, m.headerRetries,
		m.requests, m.requestsInflight, m.rejected, m.clientInflight, m.backendInflight, m.backendSelected,
		m.backendPressure, m.backendRunning, m.backendWaiting, m.backendKV, m.duration,
		m.backendCircuitState, m.backendCircuitFailures, m.poolGatewayInflight, m.poolWaiting,
		m.poolAvailableBackends, m.poolPressure, m.poolState, m.queueWait, m.ttft, m.disconnects, m.backendFailures, m.retries,
		m.inputTokens, m.outputTokens, m.cacheReadTokens, m.usageParseFails, m.usageEncodingFail, m.usagePersistFail,
		m.coordinationOperations, m.coordinationDecisions, m.coordinationLatency, m.postgresPool, m.postgresPoolFailures, m.configReconnects, m.configPollAge,
		m.activeLeases, m.localLeaseHandles, m.renewFailures, m.lostLeases, m.pendingCompletions, m.droppedCompletions,
		m.emergency, m.rateRejections, m.missingUsage, m.circuitCacheAge, m.circuitRefreshFailures,
		m.circuitReplayBacklog, m.circuitReplayDropped, m.compatibleReplicas,
	)
	m.tokenAdmission = newTokenAdmissionMetrics(m.registry)
	return m
}

func headerMode(streaming bool) string {
	if streaming {
		return "streaming"
	}
	return "non_streaming"
}
func (m *Metrics) HeaderTimeout(streaming bool) {
	m.headerTimeouts.WithLabelValues(headerMode(streaming)).Inc()
}
func (m *Metrics) HeaderRetry(streaming bool) {
	m.headerRetries.WithLabelValues(headerMode(streaming)).Inc()
}

func (m *Metrics) ObserveCoordination(backend, operation, outcome string, duration time.Duration) {
	backend = bounded(backend, "local", "postgres")
	operation = bounded(operation, "acquire", "renew", "complete", "refresh", "reconcile", "heartbeat")
	outcome = bounded(outcome, "success", "rejected", "timeout", "unavailable", "stale", "conflict")
	m.coordinationOperations.WithLabelValues(backend, operation, outcome).Inc()
	m.coordinationLatency.WithLabelValues(backend, operation, outcome).Observe(duration.Seconds())
}

// CoordinationOperation implements coordination.OperationObserver.
func (m *Metrics) CoordinationOperation(backend, operation, outcome string, duration time.Duration, reason coordination.Reason) {
	m.ObserveCoordination(backend, operation, outcome, duration)
	if reason != "" {
		m.coordinationDecisions.WithLabelValues(bounded(backend, "local", "postgres"), bounded(string(reason),
			"concurrency_exhausted", "rpm_exhausted", "tpm_exhausted", "stale_configuration", "stale_backend",
			"circuit_open", "probe_capacity_exhausted", "coordination_unavailable", "lease_lost", "stale_operation", "idempotency_conflict",
		)).Inc()
	}
	switch reason {
	case coordination.ReasonRPMExhausted:
		m.CoordinationRateRejected("rpm")
	case coordination.ReasonTPMExhausted:
		m.CoordinationRateRejected("tpm")
	}
}

func (m *Metrics) SetPostgresPool(workload string, acquired, idle, total int32, canceled int64) {
	workload = bounded(workload, "configuration", "analytics", "coordination")
	m.postgresPool.WithLabelValues(workload, "acquired").Set(float64(acquired))
	m.postgresPool.WithLabelValues(workload, "idle").Set(float64(idle))
	m.postgresPool.WithLabelValues(workload, "total").Set(float64(total))
	m.runtimeMu.Lock()
	previous := m.postgresPoolCanceled[workload]
	if canceled > previous {
		m.postgresPoolFailures.WithLabelValues(workload).Add(float64(canceled - previous))
	}
	m.postgresPoolCanceled[workload] = canceled
	m.runtimeMu.Unlock()
}

type CoordinationGauges struct {
	ActiveLeases, LocalLeaseHandles, PendingCompletions, CircuitReplayBacklog, CompatibleReplicas int
	CircuitCacheAge                                                                               time.Duration
}

func (m *Metrics) SetCoordinationGauges(v CoordinationGauges) {
	m.activeLeases.Set(float64(v.ActiveLeases))
	m.localLeaseHandles.Set(float64(v.LocalLeaseHandles))
	m.pendingCompletions.Set(float64(v.PendingCompletions))
	m.circuitReplayBacklog.Set(float64(v.CircuitReplayBacklog))
	m.compatibleReplicas.Set(float64(v.CompatibleReplicas))
	m.circuitCacheAge.Set(v.CircuitCacheAge.Seconds())
}

func (m *Metrics) CoordinationEmergency(class domain.PriorityClass, admitted bool) {
	outcome := "rejected"
	if admitted {
		outcome = "admitted"
	}
	m.emergency.WithLabelValues(bounded(string(class), "critical", "high", "normal", "background"), outcome).Inc()
}
func (m *Metrics) CoordinationRateRejected(kind string) {
	m.rateRejections.WithLabelValues(bounded(kind, "rpm", "tpm")).Inc()
}
func (m *Metrics) CoordinationRenewFailure()      { m.renewFailures.Inc() }
func (m *Metrics) CoordinationLeaseLost()         { m.lostLeases.Inc() }
func (m *Metrics) CoordinationCompletionDropped() { m.droppedCompletions.Inc() }
func (m *Metrics) CoordinationMissingUsage()      { m.missingUsage.Inc() }
func (m *Metrics) ConfigNotificationReconnect()   { m.configReconnects.Inc() }
func (m *Metrics) ConfigPollSuccess(at time.Time) { m.lastConfigPoll.Store(at.UnixNano()) }
func (m *Metrics) CircuitRefreshFailure()         { m.circuitRefreshFailures.Inc() }
func (m *Metrics) CoordinationCircuitReplayDropped(reason string, count int) {
	if count > 0 {
		m.circuitReplayDropped.WithLabelValues(bounded(reason, "expired", "overflow")).Add(float64(count))
	}
}

func bounded(value string, allowed ...string) string {
	for _, candidate := range allowed {
		if value == candidate {
			return value
		}
	}
	return "unknown"
}

func (m *Metrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.registry, promhttp.HandlerOpts{})
}

func (m *Metrics) ClientInflight(event gateway.InflightEvent, delta int) {
	requestLabels := requestMetricLabels{model: value(event.Model), priority: value(string(event.PriorityClass))}
	clientLabels := clientMetricLabels{
		client: value(event.Client), model: requestLabels.model, priority: requestLabels.priority,
	}
	m.runtimeMu.Lock()
	defer m.runtimeMu.Unlock()

	m.observedRequestLabels[requestLabels] = struct{}{}
	m.observedClientLabels[clientLabels] = struct{}{}
	requestInflight := updateInflightValue(m.requestInflightValues, requestLabels, delta)
	clientInflight := updateInflightValue(m.clientInflightValues, clientLabels, delta)
	if m.runtimeTopologyKnown {
		if _, current := m.knownRequestLabels[requestLabels]; !current {
			m.requestsInflight.DeleteLabelValues(requestLabels.model, requestLabels.priority)
			if requestInflight == 0 {
				delete(m.observedRequestLabels, requestLabels)
			}
		} else {
			m.requestsInflight.WithLabelValues(requestLabels.model, requestLabels.priority).Set(float64(requestInflight))
		}
		if _, current := m.knownClientLabels[clientLabels]; !current {
			m.clientInflight.DeleteLabelValues(clientLabels.client, clientLabels.model, clientLabels.priority)
			if clientInflight == 0 {
				delete(m.observedClientLabels, clientLabels)
			}
		} else {
			m.clientInflight.WithLabelValues(clientLabels.client, clientLabels.model, clientLabels.priority).Set(float64(clientInflight))
		}
		return
	}
	m.requestsInflight.WithLabelValues(requestLabels.model, requestLabels.priority).Set(float64(requestInflight))
	m.clientInflight.WithLabelValues(clientLabels.client, clientLabels.model, clientLabels.priority).Set(float64(clientInflight))
}

func (m *Metrics) BackendInflight(event gateway.InflightEvent, delta int) {
	labels := backendMetricLabels{model: value(event.Model), backend: value(event.Backend)}
	m.runtimeMu.Lock()
	defer m.runtimeMu.Unlock()

	if delta > 0 {
		m.backendSelected.WithLabelValues(labels.model, labels.backend).Inc()
	}
	m.observedBackendLabels[labels] = struct{}{}
	inflight := updateInflightValue(m.backendInflightValues, labels, delta)
	if m.runtimeTopologyKnown {
		if _, current := m.knownBackendLabels[labels]; !current {
			m.backendInflight.DeleteLabelValues(labels.model, labels.backend)
			if inflight == 0 {
				delete(m.observedBackendLabels, labels)
			}
			return
		}
	}
	m.backendInflight.WithLabelValues(labels.model, labels.backend).Set(float64(inflight))
}

func (m *Metrics) Complete(event gateway.RequestEvent) {
	m.tokenAdmission.observeRequest(event)
	if event.SoftTPMExpected && event.Usage == nil {
		m.CoordinationMissingUsage()
	}
	client, model := value(event.Client), value(event.Model)
	priority, status := value(string(event.PriorityClass)), statusClass(event.Status)
	backend := value(event.Backend)
	m.requests.WithLabelValues(client, model, priority, status).Inc()
	m.duration.WithLabelValues(model, backend, priority, status).Observe(event.Duration.Seconds())
	reason := event.Reason
	if event.DecisionReason != "" {
		reason = string(event.DecisionReason)
	}
	if reason != "" {
		m.rejected.WithLabelValues(client, model, priority, value(reason)).Inc()
	}
	if event.QueueOutcome != "" {
		m.queueWait.WithLabelValues(model, priority, string(event.QueueOutcome)).Observe(event.QueueWait.Seconds())
	}
	if event.TTFT > 0 {
		m.ttft.WithLabelValues(model, backend, priority).Observe(event.TTFT.Seconds())
	}
	if event.Disconnect {
		m.disconnects.WithLabelValues(model, backend, priority).Inc()
	}
	if (event.Status >= http.StatusInternalServerError || event.UpstreamFailure != "") && event.Backend != "" {
		reason := event.Reason
		if event.UpstreamFailure != "" {
			reason = event.UpstreamFailure
		}
		if reason == "" {
			reason = "upstream_status"
		}
		m.backendFailures.WithLabelValues(model, backend, reason).Inc()
	}
	if event.RetryCount > 0 {
		m.retries.WithLabelValues(model, backend).Add(float64(event.RetryCount))
	}
	if event.Usage != nil {
		m.inputTokens.WithLabelValues(client, model).Add(float64(event.Usage.InputTokens))
		m.outputTokens.WithLabelValues(client, model).Add(float64(event.Usage.OutputTokens))
		if event.Usage.CacheReadTokens != nil {
			m.cacheReadTokens.WithLabelValues(client, model).Add(float64(*event.Usage.CacheReadTokens))
		}
	}
	if event.UsageDiagnostic == "unsupported_encoding" {
		m.usageEncodingFail.Inc()
	}
	if format, ok := usageParseFailureFormat(event.UsageParseFailure); ok {
		m.usageParseFails.WithLabelValues(format).Inc()
	}
}

// UsagePersistenceFailure records a usage row that could not be persisted.
// Prometheus counters are safe for concurrent use by recorder workers.
func (m *Metrics) UsagePersistenceFailure() {
	m.usagePersistFail.Inc()
}

func (m *Metrics) SetBackend(model, backend string, runtime domain.BackendRuntime) {
	m.runtimeMu.Lock()
	defer m.runtimeMu.Unlock()
	m.setBackend(model, backend, runtime)
}

func (m *Metrics) setBackend(model, backend string, runtime domain.BackendRuntime) {
	labels := []string{value(model), value(backend)}
	m.backendPressure.WithLabelValues(labels...).Set(runtime.Pressure)
	m.backendRunning.WithLabelValues(labels...).Set(runtime.Running)
	m.backendWaiting.WithLabelValues(labels...).Set(runtime.Waiting)
	m.backendKV.WithLabelValues(labels...).Set(runtime.KVCacheUsage)
	m.backendCircuitState.WithLabelValues(labels...).Set(circuitStateValue(runtime.CircuitState))
	m.backendCircuitFailures.WithLabelValues(labels...).Set(float64(runtime.CircuitFailures))
}

func (m *Metrics) SetPool(model string, runtime domain.PoolRuntime) {
	m.runtimeMu.Lock()
	defer m.runtimeMu.Unlock()
	m.setPool(model, runtime)
}

func (m *Metrics) setPool(model string, runtime domain.PoolRuntime) {
	label := value(model)
	m.poolGatewayInflight.WithLabelValues(label).Set(float64(runtime.GatewayInflight))
	m.poolWaiting.WithLabelValues(label).Set(runtime.TotalWaiting)
	m.poolAvailableBackends.WithLabelValues(label).Set(float64(runtime.AvailableBackends))
	m.poolPressure.WithLabelValues(label).Set(runtime.BestBackendPressure)
	for _, state := range poolStates {
		stateValue := 0.0
		if runtime.State == state {
			stateValue = 1
		}
		m.poolState.WithLabelValues(label, string(state)).Set(stateValue)
	}
}

// PublishRuntime replaces the bounded current-topology gauge label set and
// publishes its latest samples atomically with respect to inflight updates.
// Historical counters and histograms are intentionally left untouched.
func (m *Metrics) PublishRuntime(pools []PoolRuntimeMetric, backends []BackendRuntimeMetric, inflight []InflightRuntimeLabels) {
	current := makeRuntimeLabelSets(pools, backends, inflight)

	m.runtimeMu.Lock()
	defer m.runtimeMu.Unlock()

	m.reconcileRuntimeLabels(current)
	m.runtimeTopologyKnown = true
	m.knownPoolLabels = current.pools
	m.knownBackendLabels = current.backends
	m.knownRequestLabels = current.requests
	m.knownClientLabels = current.clients
	m.publishRuntimeValues(pools, backends, current)
}

func makeRuntimeLabelSets(pools []PoolRuntimeMetric, backends []BackendRuntimeMetric, inflight []InflightRuntimeLabels) runtimeLabelSets {
	current := runtimeLabelSets{
		pools:    make(map[string]struct{}, len(pools)),
		backends: make(map[backendMetricLabels]struct{}, len(backends)),
		requests: make(map[requestMetricLabels]struct{}, len(inflight)),
		clients:  make(map[clientMetricLabels]struct{}, len(inflight)),
	}
	for _, pool := range pools {
		current.pools[value(pool.Model)] = struct{}{}
	}
	for _, backend := range backends {
		current.backends[backendMetricLabels{
			model: value(backend.Model), backend: value(backend.Backend),
		}] = struct{}{}
	}
	for _, labels := range inflight {
		requestLabels := requestMetricLabels{
			model: value(labels.Model), priority: value(string(labels.PriorityClass)),
		}
		current.requests[requestLabels] = struct{}{}
		current.clients[clientMetricLabels{
			client: value(labels.Client), model: requestLabels.model, priority: requestLabels.priority,
		}] = struct{}{}
	}
	return current
}

func (m *Metrics) reconcileRuntimeLabels(current runtimeLabelSets) {
	for labels := range m.knownPoolLabels {
		if _, current := current.pools[labels]; current {
			continue
		}
		m.poolGatewayInflight.DeleteLabelValues(labels)
		m.poolWaiting.DeleteLabelValues(labels)
		m.poolAvailableBackends.DeleteLabelValues(labels)
		m.poolPressure.DeleteLabelValues(labels)
		for _, state := range poolStates {
			m.poolState.DeleteLabelValues(labels, string(state))
		}
	}
	for labels := range m.knownBackendLabels {
		if _, current := current.backends[labels]; current {
			continue
		}
		m.deleteBackendRuntimeLabels(labels)
	}
	for labels := range m.observedBackendLabels {
		if _, current := current.backends[labels]; !current {
			m.backendInflight.DeleteLabelValues(labels.model, labels.backend)
			if m.backendInflightValues[labels] == 0 {
				delete(m.observedBackendLabels, labels)
			}
		}
	}
	for labels := range m.knownRequestLabels {
		if _, current := current.requests[labels]; !current {
			m.requestsInflight.DeleteLabelValues(labels.model, labels.priority)
		}
	}
	for labels := range m.observedRequestLabels {
		if _, current := current.requests[labels]; !current {
			m.requestsInflight.DeleteLabelValues(labels.model, labels.priority)
			if m.requestInflightValues[labels] == 0 {
				delete(m.observedRequestLabels, labels)
			}
		}
	}
	for labels := range m.knownClientLabels {
		if _, current := current.clients[labels]; !current {
			m.clientInflight.DeleteLabelValues(labels.client, labels.model, labels.priority)
		}
	}
	for labels := range m.observedClientLabels {
		if _, current := current.clients[labels]; !current {
			m.clientInflight.DeleteLabelValues(labels.client, labels.model, labels.priority)
			if m.clientInflightValues[labels] == 0 {
				delete(m.observedClientLabels, labels)
			}
		}
	}

}

func (m *Metrics) publishRuntimeValues(pools []PoolRuntimeMetric, backends []BackendRuntimeMetric, current runtimeLabelSets) {
	for _, pool := range pools {
		m.setPool(pool.Model, pool.Runtime)
	}
	for _, backend := range backends {
		m.setBackend(backend.Model, backend.Backend, backend.Runtime)
		labels := backendMetricLabels{model: value(backend.Model), backend: value(backend.Backend)}
		m.backendInflight.WithLabelValues(labels.model, labels.backend).Set(float64(m.backendInflightValues[labels]))
	}
	for labels := range current.requests {
		m.requestsInflight.WithLabelValues(labels.model, labels.priority).Set(float64(m.requestInflightValues[labels]))
	}
	for labels := range current.clients {
		m.clientInflight.WithLabelValues(labels.client, labels.model, labels.priority).Set(float64(m.clientInflightValues[labels]))
	}
}

func updateInflightValue[K comparable](values map[K]int, labels K, delta int) int {
	inflight := values[labels] + delta
	if inflight <= 0 {
		delete(values, labels)
		return 0
	}
	values[labels] = inflight
	return inflight
}

var poolStates = [...]domain.PoolState{
	domain.PoolNormal,
	domain.PoolBusy,
	domain.PoolSaturated,
	domain.PoolEmergency,
	domain.PoolUnavailable,
}

func (m *Metrics) deleteBackendRuntimeLabels(labels backendMetricLabels) {
	m.backendInflight.DeleteLabelValues(labels.model, labels.backend)
	m.backendPressure.DeleteLabelValues(labels.model, labels.backend)
	m.backendRunning.DeleteLabelValues(labels.model, labels.backend)
	m.backendWaiting.DeleteLabelValues(labels.model, labels.backend)
	m.backendKV.DeleteLabelValues(labels.model, labels.backend)
	m.backendCircuitState.DeleteLabelValues(labels.model, labels.backend)
	m.backendCircuitFailures.DeleteLabelValues(labels.model, labels.backend)
}

func circuitStateValue(state domain.CircuitState) float64 {
	switch state {
	case domain.CircuitClosed:
		return 0
	case domain.CircuitOpen:
		return 1
	case domain.CircuitHalfOpen:
		return 2
	default:
		return -1
	}
}

func value(input string) string {
	if input == "" {
		return "unknown"
	}
	return input
}

func statusClass(status int) string {
	if status < 100 || status > 999 {
		return "unknown"
	}
	return strconv.Itoa(status/100) + "xx"
}

func usageParseFailureFormat(input string) (string, bool) {
	format := strings.ToLower(strings.TrimSpace(input))
	if format == "" {
		return "", false
	}
	if format == "json" || format == "sse" {
		return format, true
	}
	return "", false
}

// RegisterRecorder exports process-local losses independently of storage health.
func (m *Metrics) RegisterRecorder(snapshot func() analytics.RecorderSnapshot) {
	for _, reason := range []string{"queue_full", "closed"} {
		m.registry.MustRegister(prometheus.NewCounterFunc(prometheus.CounterOpts{
			Name: "llmgw_usage_dropped_total", Help: "Eligible usage records dropped before persistence.", ConstLabels: prometheus.Labels{"reason": reason},
		}, func() float64 {
			s := snapshot()
			if reason == "closed" {
				return float64(s.Closed)
			}
			return float64(s.QueueFull)
		}))
	}
	m.registry.MustRegister(
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{Name: "llmgw_usage_queue_depth", Help: "Completed usage records waiting for the writer."}, func() float64 { return float64(snapshot().Depth) }),
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{Name: "llmgw_usage_queue_capacity", Help: "Maximum queued usage records."}, func() float64 { return float64(snapshot().Capacity) }))
}
