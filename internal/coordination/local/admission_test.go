package local_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/rislanov/vllm-priority-gateway/internal/coordination"
	"github.com/rislanov/vllm-priority-gateway/internal/coordination/local"
)

func request(id uuid.UUID, at time.Time) coordination.AdmissionRequest {
	return coordination.AdmissionRequest{LeaseID: id, OperationStartedAt: at, RequestID: "req", ReplicaID: uuid.MustParse("00000000-0000-0000-0000-000000000001"), ConfigurationRevision: 3, APIKeyID: 5, ClientID: 7, PoolID: 11, ClientPolicyRevision: 2, EffectiveClientLimit: 1, ConfiguredClientLimit: 2, PoolGatewayInflightLimit: 1, RequestsPerMinute: 60, TokensPerMinute: 100, LeaseTTL: time.Minute}
}

func TestAcquireIsAtomicAndIdempotent(t *testing.T) {
	now := time.Date(2026, 9, 14, 1, 0, 0, 0, time.UTC)
	c := local.NewAdmissionCoordinator(func() time.Time { return now })
	first := request(uuid.New(), now)
	decision, err := c.Acquire(context.Background(), first)
	if err != nil || !decision.Admitted() {
		t.Fatalf("first = %+v, %v", decision, err)
	}
	replay, err := c.Acquire(context.Background(), first)
	if err != nil || replay.Lease == nil || replay.Lease.LeaseID != first.LeaseID {
		t.Fatalf("replay = %+v, %v", replay, err)
	}
	second := request(uuid.New(), now)
	second.RequestID = "req-2"
	decision, err = c.Acquire(context.Background(), second)
	if err != nil || decision.Reason != coordination.ReasonConcurrencyExhausted {
		t.Fatalf("second = %+v, %v", decision, err)
	}
}

func TestAcquireDetectsFingerprintConflict(t *testing.T) {
	now := time.Now().UTC()
	c := local.NewAdmissionCoordinator(func() time.Time { return now })
	r := request(uuid.New(), now)
	r.LeaseTTL = 2 * time.Minute
	if d, _ := c.Acquire(context.Background(), r); !d.Admitted() {
		t.Fatalf("first = %+v", d)
	}
	r.PoolID++
	d, err := c.Acquire(context.Background(), r)
	if err != nil || d.Reason != coordination.ReasonIdempotencyConflict {
		t.Fatalf("conflict = %+v, %v", d, err)
	}
}

func TestCompletionDebitsSoftTPMOnceAfterRefillAndReleasesLease(t *testing.T) {
	now := time.Date(2026, 9, 14, 1, 0, 0, 0, time.UTC)
	c := local.NewAdmissionCoordinator(func() time.Time { return now })
	r := request(uuid.New(), now)
	r.LeaseTTL = 2 * time.Minute
	d, _ := c.Acquire(context.Background(), r)
	now = now.Add(time.Minute)
	results, err := c.Complete(context.Background(), []coordination.LeaseCompletion{{Lease: d.Lease.Identity(), Usage: &coordination.TokenUsage{InputTokens: 150, OutputTokens: 50}}})
	if err != nil || len(results) != 1 || results[0].Result != coordination.CompletionReleased {
		t.Fatalf("complete = %+v, %v", results, err)
	}
	again, _ := c.Complete(context.Background(), []coordination.LeaseCompletion{{Lease: d.Lease.Identity(), Usage: &coordination.TokenUsage{InputTokens: 150, OutputTokens: 50}}})
	if again[0].Result != coordination.CompletionAlreadyCompleted || again[0].OriginalResult != coordination.CompletionReleased {
		t.Fatalf("duplicate = %+v", again)
	}
	r2 := request(uuid.New(), now)
	r2.RequestID = "next"
	r2.EffectiveClientLimit = 2
	d2, _ := c.Acquire(context.Background(), r2)
	if d2.Reason != coordination.ReasonTPMExhausted {
		t.Fatalf("post-debit acquire = %+v", d2)
	}
}

func TestLateCompletionDebitsLatestTPMPolicyGeneration(t *testing.T) {
	now := time.Now().UTC()
	coordinator := local.NewAdmissionCoordinator(func() time.Time { return now })
	ctx := context.Background()
	oldRequest := request(uuid.New(), now)
	oldRequest.ClientPolicyRevision = 1
	oldRequest.EffectiveClientLimit = 3
	oldRequest.ConfiguredClientLimit = 3
	oldRequest.PoolGatewayInflightLimit = 0
	oldRequest.TokensPerMinute = 100
	oldDecision, err := coordinator.Acquire(ctx, oldRequest)
	if err != nil || !oldDecision.Admitted() {
		t.Fatalf("old admission = %+v, %v", oldDecision, err)
	}
	currentRequest := request(uuid.New(), now)
	currentRequest.RequestID = "current"
	currentRequest.ClientPolicyRevision = 2
	currentRequest.EffectiveClientLimit = 3
	currentRequest.ConfiguredClientLimit = 3
	currentRequest.PoolGatewayInflightLimit = 0
	currentRequest.TokensPerMinute = 10
	currentDecision, err := coordinator.Acquire(ctx, currentRequest)
	if err != nil || !currentDecision.Admitted() {
		t.Fatalf("current admission = %+v, %v", currentDecision, err)
	}
	if _, err = coordinator.Complete(ctx, []coordination.LeaseCompletion{{
		Lease: oldDecision.Lease.Identity(), Usage: &coordination.TokenUsage{InputTokens: 50},
	}}); err != nil {
		t.Fatal(err)
	}
	nextRequest := currentRequest
	nextRequest.LeaseID = uuid.New()
	nextRequest.RequestID = "next"
	next, err := coordinator.Acquire(ctx, nextRequest)
	if err != nil {
		t.Fatal(err)
	}
	if next.Reason != coordination.ReasonTPMExhausted {
		t.Fatalf("new policy debit disappeared after old completion: %+v", next)
	}
}

func TestRenewNeverResurrectsExpiredLease(t *testing.T) {
	now := time.Now().UTC()
	c := local.NewAdmissionCoordinator(func() time.Time { return now })
	r := request(uuid.New(), now)
	r.LeaseTTL = time.Second
	d, _ := c.Acquire(context.Background(), r)
	now = now.Add(time.Second)
	got, err := c.Renew(context.Background(), []coordination.LeaseIdentity{d.Lease.Identity()})
	if err != nil || got[0].Reason != coordination.ReasonLeaseLost {
		t.Fatalf("renew = %+v, %v", got, err)
	}
}

func TestUnlimitedPoolIsStillCountedWhenLimitBecomesPositive(t *testing.T) {
	now := time.Now().UTC()
	c := local.NewAdmissionCoordinator(func() time.Time { return now })
	r := request(uuid.New(), now)
	r.PoolGatewayInflightLimit = 0
	r.EffectiveClientLimit = 2
	if d, _ := c.Acquire(context.Background(), r); !d.Admitted() {
		t.Fatalf("unlimited = %+v", d)
	}
	r2 := request(uuid.New(), now)
	r2.RequestID = "second"
	r2.PoolGatewayInflightLimit = 1
	r2.EffectiveClientLimit = 2
	if d, _ := c.Acquire(context.Background(), r2); d.Reason != coordination.ReasonConcurrencyExhausted {
		t.Fatalf("transition = %+v", d)
	}
}

func TestRejectedReceiptRetainsFutureSkewUntilStrictCleanupBoundary(t *testing.T) {
	now := time.Date(2026, 9, 14, 1, 0, 0, 0, time.UTC)
	c := local.NewAdmissionCoordinator(func() time.Time { return now })
	request := request(uuid.New(), now.Add(4*time.Minute))
	request.EffectiveClientLimit = 0
	first, err := c.Acquire(context.Background(), request)
	if err != nil || first.Reason != coordination.ReasonConcurrencyExhausted {
		t.Fatalf("first=%+v err=%v", first, err)
	}
	now = now.Add(24 * time.Hour)
	beforeBoundary, _ := c.Acquire(context.Background(), request)
	if beforeBoundary.Reason != coordination.ReasonConcurrencyExhausted {
		t.Fatalf("receipt removed early: %+v", beforeBoundary)
	}
	now = now.Add(4 * time.Minute)
	atBoundary, _ := c.Acquire(context.Background(), request)
	if atBoundary.Reason != coordination.ReasonStaleOperation {
		t.Fatalf("receipt survived strict cleanup boundary: %+v", atBoundary)
	}
}

func TestUsageReplayAndUnknownReservationDebit(t *testing.T) {
	now := time.Now().UTC()
	c := local.NewAdmissionCoordinator(func() time.Time { return now })
	ctx := context.Background()
	usage := &coordination.TokenUsage{InputTokens: 12, OutputTokens: 2}
	// At frozen time a missing usage report costs nothing. Only two actual
	// completions can exhaust 28 TPM, regardless of their replay count.
	for i, actual := range []*coordination.TokenUsage{nil, usage, usage, nil} {
		req := tokenRequest(now, 100)
		req.TokensPerMinute = 28
		d, err := c.Acquire(ctx, req)
		if err != nil {
			t.Fatal(err)
		}
		if i == 3 {
			if d.Reason != coordination.ReasonTPMExhausted {
				t.Fatalf("expected TPM rejection: %+v", d)
			}
			return
		}
		if !d.Admitted() {
			t.Fatalf("admit %d: %+v", i, d)
		}
		for range 2 {
			if _, err := c.Complete(ctx, []coordination.LeaseCompletion{{Lease: d.Lease.Identity(), Usage: actual}}); err != nil {
				t.Fatal(err)
			}
			if c.PoolOutstandingTokens(req.PoolID) != 0 || c.PoolInflight(req.PoolID) != 0 {
				t.Fatal("completion leaked admission capacity")
			}
		}
	}
}
