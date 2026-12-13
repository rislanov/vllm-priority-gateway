package httpapi

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/rislanov/vllm-priority-gateway/internal/analytics"
	"github.com/rislanov/vllm-priority-gateway/internal/apikey"
	"github.com/rislanov/vllm-priority-gateway/internal/domain"
	"github.com/rislanov/vllm-priority-gateway/internal/registry"
	"github.com/rislanov/vllm-priority-gateway/internal/store"
)

type AdminStore = store.AdminStore

type AdminRegistry interface {
	Reload(context.Context) error
	Snapshot() *registry.Snapshot
	MarkKeyRevoked(id int64, at time.Time) bool
	MarkBackendDeleted(id int64) bool
}

type AdminRuntime interface {
	Reconcile([]domain.Backend) error
	Snapshot(int64, time.Time) domain.BackendRuntime
	PoolSnapshot(int64, time.Time) domain.PoolRuntime
}

type AdminDependencies struct {
	Store              AdminStore
	RecorderSnapshot   func() analytics.RecorderSnapshot
	Analytics          analytics.QueryStore
	Registry           AdminRegistry
	Runtime            AdminRuntime
	HMACSecret         []byte
	Random             io.Reader
	Now                func() time.Time
	AnalyticsRetention time.Duration
	MutationsAllowed   func() bool
}

type AdminService struct {
	store              AdminStore
	recorderSnapshot   func() analytics.RecorderSnapshot
	analytics          analytics.QueryStore
	registry           AdminRegistry
	runtime            AdminRuntime
	hmacSecret         []byte
	random             io.Reader
	now                func() time.Time
	analyticsRetention time.Duration
	mutationsAllowed   func() bool

	randomMu  sync.Mutex
	publishMu sync.Mutex
	stateMu   sync.RWMutex
	degraded  string
}

func NewAdminService(dependencies AdminDependencies) (*AdminService, error) {
	if dependencies.Store == nil || dependencies.Analytics == nil || dependencies.Registry == nil || dependencies.Runtime == nil {
		return nil, errors.New("admin store, analytics, registry, and runtime are required")
	}
	if len(dependencies.HMACSecret) < 32 {
		return nil, errors.New("admin API-key HMAC secret must contain at least 32 bytes")
	}
	randomSource := dependencies.Random
	if randomSource == nil {
		randomSource = rand.Reader
	}
	now := dependencies.Now
	if now == nil {
		now = time.Now
	}
	return &AdminService{
		recorderSnapshot: dependencies.RecorderSnapshot,
		store:            dependencies.Store, analytics: dependencies.Analytics, registry: dependencies.Registry, runtime: dependencies.Runtime,
		hmacSecret: append([]byte(nil), dependencies.HMACSecret...), random: randomSource, now: now,
		mutationsAllowed: dependencies.MutationsAllowed, analyticsRetention: dependencies.AnalyticsRetention,
	}, nil
}

var errAdminMutationsUnavailable = errors.New("configuration mutations are temporarily unavailable")

func (s *AdminService) requireMutationAvailability() error {
	if s.mutationsAllowed != nil && !s.mutationsAllowed() {
		return errAdminMutationsUnavailable
	}
	return nil
}

type ClientInput struct {
	Name                 string               `json:"name"`
	Enabled              bool                 `json:"enabled"`
	PriorityClass        domain.PriorityClass `json:"priorityClass"`
	VLLMPriority         int                  `json:"vllmPriority"`
	MaxConcurrency       int                  `json:"maxConcurrency"`
	RequestsPerMinute    int64                `json:"requestsPerMinute"`
	TokensPerMinute      int64                `json:"tokensPerMinute"`
	MaxInputTokens       *int64               `json:"maxInputTokens"`
	MaxOutputTokens      *int64               `json:"maxOutputTokens"`
	DefaultOutputTokens  *int64               `json:"defaultOutputTokens"`
	MaxOutstandingTokens *int64               `json:"maxOutstandingTokens"`
	ModelPoolIDs         []int64              `json:"modelPoolIds"`
}

type PoolInput struct {
	PublicModelName      string                   `json:"publicModelName"`
	UpstreamModelName    string                   `json:"upstreamModelName"`
	Enabled              bool                     `json:"enabled"`
	MaxGatewayInflight   int                      `json:"maxGatewayInflight"`
	HighPriorityReserve  int                      `json:"highPriorityReserve"`
	MaxWaiting           int                      `json:"maxWaiting"`
	RequestSizeAdmission *RequestSizeAdmissionDTO `json:"requestSizeAdmission"`
}

type BackendInput struct {
	ModelPoolID       int64   `json:"modelPoolId"`
	Name              string  `json:"name"`
	BaseURL           string  `json:"baseUrl"`
	Enabled           bool    `json:"enabled"`
	Draining          bool    `json:"draining"`
	CapacityHint      float64 `json:"capacityHint"`
	RunningSoftLimit  float64 `json:"runningSoftLimit"`
	UpstreamAPIKeyEnv string  `json:"upstreamApiKeyEnv"`
}

type KeyInput struct {
	ExpiresAt *time.Time `json:"expiresAt"`
}

type AdminClient struct {
	ID                int64                `json:"id"`
	Revision          int64                `json:"revision"`
	Name              string               `json:"name"`
	Enabled           bool                 `json:"enabled"`
	PriorityClass     domain.PriorityClass `json:"priorityClass"`
	VLLMPriority      int                  `json:"vllmPriority"`
	MaxConcurrency    int                  `json:"maxConcurrency"`
	RequestsPerMinute int64                `json:"requestsPerMinute"`
	TokensPerMinute   int64                `json:"tokensPerMinute"`
	domain.RequestSizeLimits
	MaxOutstandingTokens int64    `json:"maxOutstandingTokens"`
	ModelPoolIDs         []int64  `json:"modelPoolIds"`
	Models               []string `json:"models"`
}

type AdminKey struct {
	ID         int64      `json:"id"`
	ClientID   int64      `json:"clientId"`
	Client     string     `json:"client"`
	Prefix     string     `json:"prefix"`
	CreatedAt  time.Time  `json:"createdAt"`
	ExpiresAt  *time.Time `json:"expiresAt,omitempty"`
	RevokedAt  *time.Time `json:"revokedAt,omitempty"`
	LastUsedAt *time.Time `json:"lastUsedAt,omitempty"`
	Status     string     `json:"status"`
}

type AdminPool struct {
	ID                   int64                   `json:"id"`
	Revision             int64                   `json:"revision"`
	PublicModelName      string                  `json:"publicModelName"`
	UpstreamModelName    string                  `json:"upstreamModelName"`
	Enabled              bool                    `json:"enabled"`
	MaxGatewayInflight   int                     `json:"maxGatewayInflight"`
	HighPriorityReserve  int                     `json:"highPriorityReserve"`
	MaxWaiting           int                     `json:"maxWaiting"`
	RequestSizeAdmission RequestSizeAdmissionDTO `json:"requestSizeAdmission"`
	Runtime              domain.PoolRuntime      `json:"runtime"`
}

type AdminBackend struct {
	ID                int64                 `json:"id"`
	Revision          int64                 `json:"revision"`
	ModelPoolID       int64                 `json:"modelPoolId"`
	ModelPool         string                `json:"modelPool"`
	Name              string                `json:"name"`
	BaseURL           string                `json:"baseUrl"`
	Enabled           bool                  `json:"enabled"`
	Draining          bool                  `json:"draining"`
	CapacityHint      float64               `json:"capacityHint"`
	RunningSoftLimit  float64               `json:"runningSoftLimit"`
	UpstreamAPIKeyEnv string                `json:"upstreamApiKeyEnv,omitempty"`
	Runtime           domain.BackendRuntime `json:"runtime"`
}

type AdminView struct {
	Revision int64          `json:"revision"`
	Degraded string         `json:"degraded,omitempty"`
	Clients  []AdminClient  `json:"clients"`
	Keys     []AdminKey     `json:"keys"`
	Pools    []AdminPool    `json:"pools"`
	Backends []AdminBackend `json:"backends"`
}

type CreatedKey struct {
	AdminKey
	Secret string `json:"secret"`
}

func (s *AdminService) View() AdminView {
	snapshot := s.registry.Snapshot()
	at := s.now().UTC()
	view := AdminView{Revision: snapshot.Revision}
	s.stateMu.RLock()
	view.Degraded = s.degraded
	s.stateMu.RUnlock()

	for _, client := range snapshot.Clients {
		item := AdminClient{
			ID: client.ID, Revision: client.Revision, Name: client.Name, Enabled: client.Enabled, PriorityClass: client.PriorityClass,
			VLLMPriority: client.VLLMPriority, MaxConcurrency: client.MaxConcurrency,
			RequestsPerMinute: client.RequestsPerMinute, TokensPerMinute: client.TokensPerMinute,
			RequestSizeLimits: client.RequestSizeLimits, MaxOutstandingTokens: client.MaxOutstandingTokens,
		}
		for poolID, allowed := range snapshot.Access[client.ID] {
			if !allowed {
				continue
			}
			item.ModelPoolIDs = append(item.ModelPoolIDs, poolID)
			if pool, ok := snapshot.PoolsByID[poolID]; ok {
				item.Models = append(item.Models, pool.PublicModelName)
			}
		}
		sort.Slice(item.ModelPoolIDs, func(i, j int) bool { return item.ModelPoolIDs[i] < item.ModelPoolIDs[j] })
		sort.Strings(item.Models)
		view.Clients = append(view.Clients, item)
	}
	for _, candidates := range snapshot.KeyCandidates {
		for _, key := range candidates {
			status := "active"
			if key.RevokedAt != nil {
				status = "revoked"
			} else if key.ExpiresAt != nil && !key.ExpiresAt.After(at) {
				status = "expired"
			}
			client := snapshot.Clients[key.ClientID]
			view.Keys = append(view.Keys, AdminKey{
				ID: key.ID, ClientID: key.ClientID, Client: client.Name, Prefix: key.Prefix,
				CreatedAt: key.CreatedAt, ExpiresAt: key.ExpiresAt, RevokedAt: key.RevokedAt,
				LastUsedAt: key.LastUsedAt, Status: status,
			})
		}
	}
	for _, pool := range snapshot.PoolsByID {
		view.Pools = append(view.Pools, AdminPool{
			ID: pool.ID, Revision: pool.Revision, PublicModelName: pool.PublicModelName, UpstreamModelName: pool.UpstreamModelName,
			Enabled: pool.Enabled, MaxGatewayInflight: pool.MaxGatewayInflight, HighPriorityReserve: pool.HighPriorityReserve, MaxWaiting: pool.MaxWaiting,
			RequestSizeAdmission: requestSizeAdmissionDTO(pool.RequestSizeAdmission),
			Runtime:              s.runtime.PoolSnapshot(pool.ID, at),
		})
	}
	for _, backend := range snapshot.BackendsByID {
		pool := snapshot.PoolsByID[backend.ModelPoolID]
		view.Backends = append(view.Backends, AdminBackend{
			ID: backend.ID, Revision: backend.Revision, ModelPoolID: backend.ModelPoolID, ModelPool: pool.PublicModelName,
			Name: backend.Name, BaseURL: backend.BaseURL, Enabled: backend.Enabled, Draining: backend.Draining,
			CapacityHint: backend.CapacityHint, RunningSoftLimit: backend.RunningSoftLimit,
			UpstreamAPIKeyEnv: backend.UpstreamAPIKeyEnv, Runtime: s.runtime.Snapshot(backend.ID, at),
		})
	}
	sort.Slice(view.Clients, func(i, j int) bool { return view.Clients[i].Name < view.Clients[j].Name })
	sort.Slice(view.Keys, func(i, j int) bool { return view.Keys[i].ID < view.Keys[j].ID })
	sort.Slice(view.Pools, func(i, j int) bool { return view.Pools[i].PublicModelName < view.Pools[j].PublicModelName })
	sort.Slice(view.Backends, func(i, j int) bool { return view.Backends[i].Name < view.Backends[j].Name })
	return view
}

func (s *AdminService) CreateClient(ctx context.Context, input ClientInput) (AdminClient, error) {
	if err := s.requireMutationAvailability(); err != nil {
		return AdminClient{}, err
	}
	created, err := s.store.CreateClient(ctx, store.CreateClientParams(input))
	if err != nil {
		return AdminClient{}, err
	}
	if err := s.publish(ctx); err != nil {
		return AdminClient{}, err
	}
	return s.client(created.ID), nil
}

func (s *AdminService) UpdateClient(ctx context.Context, id int64, input ClientInput) (AdminClient, error) {
	if err := s.requireMutationAvailability(); err != nil {
		return AdminClient{}, err
	}
	updated, err := s.store.UpdateClient(ctx, id, store.UpdateClientParams(input))
	if err != nil {
		return AdminClient{}, err
	}
	if err := s.publish(ctx); err != nil {
		return AdminClient{}, err
	}
	return s.client(updated.ID), nil
}

func (s *AdminService) DeleteClient(ctx context.Context, id int64) error {
	if err := s.requireMutationAvailability(); err != nil {
		return err
	}
	s.publishMu.Lock()
	defer s.publishMu.Unlock()

	keyIDs, err := s.store.DeleteClient(ctx, id)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			if publishErr := s.publishLocked(ctx); publishErr != nil {
				return publishErr
			}
		}
		return err
	}
	revokedAt := s.now().UTC()
	for _, keyID := range keyIDs {
		s.registry.MarkKeyRevoked(keyID, revokedAt)
	}
	return s.publishLocked(ctx)
}

func (s *AdminService) CreateKey(ctx context.Context, clientID int64, input KeyInput) (CreatedKey, error) {
	if err := s.requireMutationAvailability(); err != nil {
		return CreatedKey{}, err
	}
	s.randomMu.Lock()
	plain, err := apikey.Generate(s.random)
	s.randomMu.Unlock()
	if err != nil {
		return CreatedKey{}, err
	}
	s.publishMu.Lock()
	defer s.publishMu.Unlock()
	key, err := s.store.CreateAPIKey(ctx, store.CreateAPIKeyParams{
		ClientID: clientID, Prefix: plain.Prefix, SecretHash: apikey.Digest(s.hmacSecret, plain.Value), ExpiresAt: input.ExpiresAt,
	})
	if err != nil {
		return CreatedKey{}, err
	}
	if err := s.publishLocked(ctx); err != nil {
		return CreatedKey{}, err
	}
	client := s.registry.Snapshot().Clients[clientID]
	return CreatedKey{AdminKey: AdminKey{
		ID: key.ID, ClientID: key.ClientID, Client: client.Name, Prefix: key.Prefix,
		CreatedAt: key.CreatedAt, ExpiresAt: key.ExpiresAt, Status: "active",
	}, Secret: plain.Value}, nil
}

func (s *AdminService) RevokeKey(ctx context.Context, id int64) error {
	if err := s.requireMutationAvailability(); err != nil {
		return err
	}
	if err := s.store.RevokeAPIKey(ctx, id); err != nil {
		return err
	}
	s.publishMu.Lock()
	defer s.publishMu.Unlock()
	s.registry.MarkKeyRevoked(id, s.now().UTC())
	return s.publishLocked(ctx)
}

func (s *AdminService) CreatePool(ctx context.Context, input PoolInput) (AdminPool, error) {
	if err := s.requireMutationAvailability(); err != nil {
		return AdminPool{}, err
	}
	pool, err := s.store.CreatePool(ctx, input.storeParams())
	if err != nil {
		return AdminPool{}, err
	}
	if err := s.publish(ctx); err != nil {
		return AdminPool{}, err
	}
	return s.pool(pool.ID), nil
}

func (s *AdminService) UpdatePool(ctx context.Context, id int64, input PoolInput) (AdminPool, error) {
	if err := s.requireMutationAvailability(); err != nil {
		return AdminPool{}, err
	}
	pool, err := s.store.UpdatePool(ctx, id, input.storeParams())
	if err != nil {
		return AdminPool{}, err
	}
	if err := s.publish(ctx); err != nil {
		return AdminPool{}, err
	}
	return s.pool(pool.ID), nil
}

func (s *AdminService) DeletePool(ctx context.Context, id int64) error {
	if err := s.requireMutationAvailability(); err != nil {
		return err
	}
	if err := s.store.DeletePool(ctx, id); err != nil {
		return err
	}
	return s.publish(ctx)
}

func (s *AdminService) CreateBackend(ctx context.Context, input BackendInput) (AdminBackend, error) {
	if err := s.requireMutationAvailability(); err != nil {
		return AdminBackend{}, err
	}
	backend, err := s.store.CreateBackend(ctx, store.CreateBackendParams(input))
	if err != nil {
		return AdminBackend{}, err
	}
	if err := s.publish(ctx); err != nil {
		return AdminBackend{}, err
	}
	return s.backend(backend.ID), nil
}

func (s *AdminService) UpdateBackend(ctx context.Context, id int64, input BackendInput) (AdminBackend, error) {
	if err := s.requireMutationAvailability(); err != nil {
		return AdminBackend{}, err
	}
	backend, err := s.store.UpdateBackend(ctx, id, store.UpdateBackendParams(input))
	if err != nil {
		return AdminBackend{}, err
	}
	if err := s.publish(ctx); err != nil {
		return AdminBackend{}, err
	}
	return s.backend(backend.ID), nil
}

func (s *AdminService) DeleteBackend(ctx context.Context, id int64) error {
	if err := s.requireMutationAvailability(); err != nil {
		return err
	}
	s.publishMu.Lock()
	defer s.publishMu.Unlock()

	deleteErr := s.store.DeleteBackend(ctx, id)
	if deleteErr != nil && !errors.Is(deleteErr, sql.ErrNoRows) {
		return deleteErr
	}
	s.registry.MarkBackendDeleted(id)
	if err := s.reconcileCurrentBackends(); err != nil {
		s.setDegraded(err)
		return fmt.Errorf("reconcile backend monitors: %w", err)
	}
	if err := s.publishLocked(ctx); err != nil {
		return err
	}
	return deleteErr
}

func (s *AdminService) SetBackendDraining(ctx context.Context, id int64, draining bool) (AdminBackend, error) {
	if err := s.requireMutationAvailability(); err != nil {
		return AdminBackend{}, err
	}
	if err := s.store.SetBackendDraining(ctx, id, draining); err != nil {
		return AdminBackend{}, err
	}
	if err := s.publish(ctx); err != nil {
		return AdminBackend{}, err
	}
	return s.backend(id), nil
}

func (s *AdminService) publish(ctx context.Context) error {
	s.publishMu.Lock()
	defer s.publishMu.Unlock()
	return s.publishLocked(ctx)
}

func (s *AdminService) publishLocked(ctx context.Context) error {
	publishCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	if err := s.registry.Reload(publishCtx); err != nil {
		s.setDegraded(err)
		return fmt.Errorf("publish configuration: %w", err)
	}
	if err := s.reconcileCurrentBackends(); err != nil {
		s.setDegraded(err)
		return fmt.Errorf("reconcile backend monitors: %w", err)
	}
	s.setDegraded(nil)
	return nil
}

func (s *AdminService) reconcileCurrentBackends() error {
	snapshot := s.registry.Snapshot()
	backends := make([]domain.Backend, 0, len(snapshot.BackendsByID))
	for _, backend := range snapshot.BackendsByID {
		backends = append(backends, backend)
	}
	return s.runtime.Reconcile(backends)
}

func (s *AdminService) setDegraded(err error) {
	s.stateMu.Lock()
	if err == nil {
		s.degraded = ""
	} else {
		s.degraded = "Configuration update could not be published"
	}
	s.stateMu.Unlock()
}

func (s *AdminService) client(id int64) AdminClient {
	for _, client := range s.View().Clients {
		if client.ID == id {
			return client
		}
	}
	return AdminClient{}
}

func (s *AdminService) pool(id int64) AdminPool {
	for _, pool := range s.View().Pools {
		if pool.ID == id {
			return pool
		}
	}
	return AdminPool{}
}

func (s *AdminService) backend(id int64) AdminBackend {
	for _, backend := range s.View().Backends {
		if backend.ID == id {
			return backend
		}
	}
	return AdminBackend{}
}

func NewAdminAPI(service *AdminService) http.Handler {
	router := chi.NewRouter()
	router.Route("/admin/api", func(router chi.Router) {
		router.Get("/analytics", analyticsHandler(service))
		router.Get("/analytics/requests", analyticsRequestsHandler(service))
		router.Get("/analytics/export.csv", analyticsCSVHandler(service))
		router.Get("/clients", func(writer http.ResponseWriter, _ *http.Request) {
			view := service.View()
			writeAdminJSON(writer, http.StatusOK, map[string]any{"revision": view.Revision, "clients": view.Clients})
		})
		router.Post("/clients", createClientHandler(service))
		router.Put("/clients/{id}", updateClientHandler(service))
		router.Delete("/clients/{id}", deleteHandler(service.DeleteClient))
		router.Post("/clients/{id}/keys", createKeyHandler(service))
		router.Delete("/keys/{id}", revokeKeyHandler(service))
		router.Get("/pools", func(writer http.ResponseWriter, _ *http.Request) {
			view := service.View()
			writeAdminJSON(writer, http.StatusOK, map[string]any{"revision": view.Revision, "pools": view.Pools})
		})
		router.Post("/pools", createPoolHandler(service))
		router.Put("/pools/{id}", updatePoolHandler(service))
		router.Delete("/pools/{id}", deleteHandler(service.DeletePool))
		router.Get("/backends", func(writer http.ResponseWriter, _ *http.Request) {
			view := service.View()
			writeAdminJSON(writer, http.StatusOK, map[string]any{"revision": view.Revision, "backends": view.Backends})
		})
		router.Post("/backends", createBackendHandler(service))
		router.Put("/backends/{id}", updateBackendHandler(service))
		router.Delete("/backends/{id}", deleteHandler(service.DeleteBackend))
		router.Post("/backends/{id}/drain", drainHandler(service, true))
		router.Post("/backends/{id}/resume", drainHandler(service, false))
		router.Get("/status", func(writer http.ResponseWriter, _ *http.Request) {
			writeAdminJSON(writer, http.StatusOK, service.View())
		})
	})
	return router
}

func createClientHandler(service *AdminService) http.HandlerFunc {
	return func(writer http.ResponseWriter, request *http.Request) {
		var input ClientInput
		if !decodeAdminJSON(writer, request, &input) {
			return
		}
		value, err := service.CreateClient(request.Context(), input)
		writeAdminResult(writer, http.StatusCreated, value, err)
	}
}

func updateClientHandler(service *AdminService) http.HandlerFunc {
	return func(writer http.ResponseWriter, request *http.Request) {
		id, ok := adminID(writer, request)
		if !ok {
			return
		}
		var input ClientInput
		if !decodeAdminJSON(writer, request, &input) {
			return
		}
		value, err := service.UpdateClient(request.Context(), id, input)
		writeAdminResult(writer, http.StatusOK, value, err)
	}
}

func createKeyHandler(service *AdminService) http.HandlerFunc {
	return func(writer http.ResponseWriter, request *http.Request) {
		id, ok := adminID(writer, request)
		if !ok {
			return
		}
		var input KeyInput
		if !decodeAdminJSON(writer, request, &input) {
			return
		}
		value, err := service.CreateKey(request.Context(), id, input)
		writeAdminResult(writer, http.StatusCreated, value, err)
	}
}

func revokeKeyHandler(service *AdminService) http.HandlerFunc {
	return func(writer http.ResponseWriter, request *http.Request) {
		id, ok := adminID(writer, request)
		if !ok {
			return
		}
		if err := service.RevokeKey(request.Context(), id); err != nil {
			writeAdminError(writer, err)
			return
		}
		writer.WriteHeader(http.StatusNoContent)
	}
}

func deleteHandler(deleteValue func(context.Context, int64) error) http.HandlerFunc {
	return func(writer http.ResponseWriter, request *http.Request) {
		id, ok := adminID(writer, request)
		if !ok {
			return
		}
		if err := deleteValue(request.Context(), id); err != nil {
			writeAdminError(writer, err)
			return
		}
		writer.WriteHeader(http.StatusNoContent)
	}
}

func createPoolHandler(service *AdminService) http.HandlerFunc {
	return func(writer http.ResponseWriter, request *http.Request) {
		var input PoolInput
		if !decodeAdminJSON(writer, request, &input) {
			return
		}
		value, err := service.CreatePool(request.Context(), input)
		writeAdminResult(writer, http.StatusCreated, value, err)
	}
}

func updatePoolHandler(service *AdminService) http.HandlerFunc {
	return func(writer http.ResponseWriter, request *http.Request) {
		id, ok := adminID(writer, request)
		if !ok {
			return
		}
		var input PoolInput
		if !decodeAdminJSON(writer, request, &input) {
			return
		}
		value, err := service.UpdatePool(request.Context(), id, input)
		writeAdminResult(writer, http.StatusOK, value, err)
	}
}

func createBackendHandler(service *AdminService) http.HandlerFunc {
	return func(writer http.ResponseWriter, request *http.Request) {
		var input BackendInput
		if !decodeAdminJSON(writer, request, &input) {
			return
		}
		value, err := service.CreateBackend(request.Context(), input)
		writeAdminResult(writer, http.StatusCreated, value, err)
	}
}

func updateBackendHandler(service *AdminService) http.HandlerFunc {
	return func(writer http.ResponseWriter, request *http.Request) {
		id, ok := adminID(writer, request)
		if !ok {
			return
		}
		var input BackendInput
		if !decodeAdminJSON(writer, request, &input) {
			return
		}
		value, err := service.UpdateBackend(request.Context(), id, input)
		writeAdminResult(writer, http.StatusOK, value, err)
	}
}

func drainHandler(service *AdminService, draining bool) http.HandlerFunc {
	return func(writer http.ResponseWriter, request *http.Request) {
		id, ok := adminID(writer, request)
		if !ok {
			return
		}
		value, err := service.SetBackendDraining(request.Context(), id, draining)
		writeAdminResult(writer, http.StatusOK, value, err)
	}
}

func decodeAdminJSON(writer http.ResponseWriter, request *http.Request, output any) bool {
	request.Body = http.MaxBytesReader(writer, request.Body, 1<<20)
	decoder := json.NewDecoder(request.Body)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(output); err != nil {
		writeAdminJSONError(writer, http.StatusBadRequest, "invalid_json", "Request body must be valid JSON")
		return false
	}
	if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		writeAdminJSONError(writer, http.StatusBadRequest, "invalid_json", "Request body must contain one JSON value")
		return false
	}
	return true
}

func adminID(writer http.ResponseWriter, request *http.Request) (int64, bool) {
	id, err := strconv.ParseInt(chi.URLParam(request, "id"), 10, 64)
	if err != nil || id <= 0 {
		writeAdminJSONError(writer, http.StatusBadRequest, "invalid_id", "Resource ID must be a positive integer")
		return 0, false
	}
	return id, true
}

func writeAdminResult(writer http.ResponseWriter, status int, value any, err error) {
	if err != nil {
		writeAdminError(writer, err)
		return
	}
	writeAdminJSON(writer, status, value)
}

func writeAdminError(writer http.ResponseWriter, err error) {
	message := err.Error()
	status, code := http.StatusBadRequest, "validation_error"
	var pgErr *pgconn.PgError
	var connectErr *pgconn.ConnectError
	var networkErr net.Error
	switch {
	case errors.Is(err, errAdminMutationsUnavailable):
		status, code = http.StatusServiceUnavailable, "configuration_unavailable"
		message = "Configuration mutations are temporarily unavailable"
	case errors.Is(err, sql.ErrNoRows), errors.Is(err, pgx.ErrNoRows):
		status, code = http.StatusNotFound, "not_found"
		message = "Resource not found"
	case errors.As(err, &pgErr) && (pgErr.Code == "23503" || pgErr.Code == "23505"):
		status, code = http.StatusConflict, "conflict"
		message = "Configuration conflicts with an existing or referenced resource"
	case errors.As(err, &pgErr) && pgErr.Code == "23514":
		message = "Configuration value is outside the supported range"
	case errors.Is(err, store.ErrPoolHasBackends):
		status, code = http.StatusConflict, "conflict"
	case store.IsTemporary(err):
		status, code = http.StatusServiceUnavailable, "storage_unavailable"
		message = "Storage is temporarily unavailable"
	case strings.Contains(message, "UNIQUE constraint failed"), strings.Contains(message, "FOREIGN KEY constraint failed"):
		status, code = http.StatusConflict, "conflict"
	case strings.Contains(message, "publish configuration"), strings.Contains(message, "reconcile backend monitors"):
		status, code = http.StatusServiceUnavailable, "configuration_degraded"
		message = "Configuration update could not be published"
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, context.Canceled),
		errors.Is(err, io.EOF), errors.Is(err, io.ErrUnexpectedEOF),
		errors.As(err, &pgErr), errors.As(err, &connectErr), errors.As(err, &networkErr),
		strings.Contains(message, "PostgreSQL"):
		status, code = http.StatusServiceUnavailable, "configuration_unavailable"
		message = "Configuration mutations are temporarily unavailable"
	}
	writeAdminJSONError(writer, status, code, message)
}

func writeAdminJSONError(writer http.ResponseWriter, status int, code, message string) {
	writeAdminJSON(writer, status, map[string]any{"error": map[string]string{"code": code, "message": message}})
}

func writeAdminJSON(writer http.ResponseWriter, status int, value any) {
	writer.Header().Set("Content-Type", "application/json; charset=utf-8")
	writer.WriteHeader(status)
	_ = json.NewEncoder(writer).Encode(value)
}

func (s *AdminService) RecorderSnapshot() analytics.RecorderSnapshot {
	if s.recorderSnapshot == nil {
		return analytics.RecorderSnapshot{}
	}
	return s.recorderSnapshot()
}
