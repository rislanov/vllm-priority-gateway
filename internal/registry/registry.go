package registry

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/rislanov/vllm-priority-gateway/internal/domain"
)

type Data struct {
	Revision int64
	Clients  []domain.Client
	Keys     []domain.APIKey
	Pools    []domain.ModelPool
	Access   []domain.ClientModelAccess
	Backends []domain.Backend
}

type Snapshot struct {
	Revision       int64
	Clients        map[int64]domain.Client
	KeyCandidates  map[string][]domain.APIKey
	PoolsByID      map[int64]domain.ModelPool
	PoolsByName    map[string]domain.ModelPool
	Access         map[int64]map[int64]bool
	BackendsByID   map[int64]domain.Backend
	BackendsByPool map[int64][]domain.Backend
}

type Loader interface {
	LoadSnapshot(context.Context) (Data, error)
}

type Registry struct {
	loader         Loader
	current        atomic.Pointer[Snapshot]
	publication    sync.RWMutex
	backendDeletes atomic.Uint64
}

func New(loader Loader) *Registry {
	registry := &Registry{loader: loader}
	empty := newSnapshot()
	empty.Revision = -1
	registry.current.Store(&empty)
	return registry
}

func (r *Registry) Reload(ctx context.Context) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		deletes := r.backendDeletes.Load()
		data, err := r.loader.LoadSnapshot(ctx)
		if err != nil {
			return fmt.Errorf("load registry snapshot: %w", err)
		}
		snapshot, err := indexData(data)
		if err != nil {
			return err
		}

		r.publication.Lock()
		current := r.current.Load()
		if snapshot.Revision <= current.Revision {
			r.publication.Unlock()
			return nil
		}
		// The local delete overlay keeps the previous durable revision. A load
		// that started before deletion can therefore look newer and resurrect a
		// backend. Retry outside the lock so reads never hold up admission.
		if deletes != r.backendDeletes.Load() {
			r.publication.Unlock()
			continue
		}
		candidate := mergeKeyRuntimeState(snapshot, current)
		r.current.Store(&candidate)
		r.publication.Unlock()
		return nil
	}
}

func mergeKeyRuntimeState(candidate Snapshot, current *Snapshot) Snapshot {
	currentByID := make(map[int64]domain.APIKey)
	for _, candidates := range current.KeyCandidates {
		for _, key := range candidates {
			currentByID[key.ID] = key
		}
	}
	merged := candidate
	merged.KeyCandidates = make(map[string][]domain.APIKey, len(candidate.KeyCandidates))
	for prefix, candidates := range candidate.KeyCandidates {
		copied := append([]domain.APIKey(nil), candidates...)
		for index := range copied {
			state, exists := currentByID[copied[index].ID]
			if !exists {
				continue
			}
			if copied[index].RevokedAt == nil && state.RevokedAt != nil {
				copied[index].RevokedAt = state.RevokedAt
			}
			if state.LastUsedAt != nil && (copied[index].LastUsedAt == nil || state.LastUsedAt.After(*copied[index].LastUsedAt)) {
				copied[index].LastUsedAt = state.LastUsedAt
			}
		}
		merged.KeyCandidates[prefix] = copied
	}
	return merged
}

// MarkKeyRevoked immediately publishes a fail-closed view after durable
// revocation, before a complete database snapshot is reloaded.
func (r *Registry) MarkKeyRevoked(id int64, at time.Time) bool {
	return r.updateKey(id, func(key *domain.APIKey) {
		value := at.UTC()
		key.RevokedAt = &value
	})
}

// MarkBackendDeleted immediately publishes a fail-closed view after durable
// deletion, before a complete database snapshot is reloaded.
func (r *Registry) MarkBackendDeleted(id int64) bool {
	r.publication.Lock()
	defer r.publication.Unlock()
	// Even an ID absent from this replica may exist in a pending load.
	r.backendDeletes.Add(1)
	for {
		current := r.current.Load()
		backend, found := current.BackendsByID[id]
		if !found {
			return false
		}
		updated := *current
		updated.BackendsByID = make(map[int64]domain.Backend, len(current.BackendsByID)-1)
		for backendID, candidate := range current.BackendsByID {
			if backendID != id {
				updated.BackendsByID[backendID] = candidate
			}
		}
		updated.BackendsByPool = make(map[int64][]domain.Backend, len(current.BackendsByPool))
		for poolID, candidates := range current.BackendsByPool {
			copied := make([]domain.Backend, 0, len(candidates))
			for _, candidate := range candidates {
				if candidate.ID != id {
					copied = append(copied, candidate)
				}
			}
			if len(copied) > 0 || poolID != backend.ModelPoolID {
				updated.BackendsByPool[poolID] = copied
			}
		}
		if r.current.CompareAndSwap(current, &updated) {
			return true
		}
	}
}

// MarkKeyUsed updates the non-policy usage projection without changing the
// durable configuration revision.
func (r *Registry) MarkKeyUsed(id int64, at time.Time) bool {
	return r.updateKey(id, func(key *domain.APIKey) {
		value := at.UTC()
		key.LastUsedAt = &value
	})
}

func (r *Registry) updateKey(id int64, update func(*domain.APIKey)) bool {
	r.publication.Lock()
	defer r.publication.Unlock()
	for {
		current := r.current.Load()
		updated := *current
		updated.KeyCandidates = make(map[string][]domain.APIKey, len(current.KeyCandidates))
		found := false
		for prefix, candidates := range current.KeyCandidates {
			copied := append([]domain.APIKey(nil), candidates...)
			for index := range copied {
				if copied[index].ID == id {
					update(&copied[index])
					found = true
				}
			}
			updated.KeyCandidates[prefix] = copied
		}
		if !found {
			return false
		}
		if r.current.CompareAndSwap(current, &updated) {
			return true
		}
	}
}

func (r *Registry) Snapshot() *Snapshot {
	return r.current.Load()
}

// WithSnapshot orders an admission allocation against configuration publication.
// The callback must not publish a snapshot or reload the registry.
func (r *Registry) WithSnapshot(read func(*Snapshot)) {
	r.publication.RLock()
	defer r.publication.RUnlock()
	read(r.current.Load())
}

func newSnapshot() Snapshot {
	return Snapshot{
		Clients:        make(map[int64]domain.Client),
		KeyCandidates:  make(map[string][]domain.APIKey),
		PoolsByID:      make(map[int64]domain.ModelPool),
		PoolsByName:    make(map[string]domain.ModelPool),
		Access:         make(map[int64]map[int64]bool),
		BackendsByID:   make(map[int64]domain.Backend),
		BackendsByPool: make(map[int64][]domain.Backend),
	}
}

func indexData(data Data) (Snapshot, error) {
	snapshot := newSnapshot()
	snapshot.Revision = data.Revision

	for _, client := range data.Clients {
		if _, exists := snapshot.Clients[client.ID]; exists {
			return Snapshot{}, fmt.Errorf("duplicate client ID %d", client.ID)
		}
		snapshot.Clients[client.ID] = client
	}
	for _, pool := range data.Pools {
		if _, exists := snapshot.PoolsByID[pool.ID]; exists {
			return Snapshot{}, fmt.Errorf("duplicate model pool ID %d", pool.ID)
		}
		if _, exists := snapshot.PoolsByName[pool.PublicModelName]; exists {
			return Snapshot{}, fmt.Errorf("duplicate public model name %q", pool.PublicModelName)
		}
		snapshot.PoolsByID[pool.ID] = pool
		snapshot.PoolsByName[pool.PublicModelName] = pool
	}
	for _, key := range data.Keys {
		if _, exists := snapshot.Clients[key.ClientID]; !exists {
			return Snapshot{}, fmt.Errorf("API key %d references missing client %d", key.ID, key.ClientID)
		}
		snapshot.KeyCandidates[key.Prefix] = append(snapshot.KeyCandidates[key.Prefix], key)
	}
	for _, access := range data.Access {
		if _, exists := snapshot.Clients[access.ClientID]; !exists {
			return Snapshot{}, fmt.Errorf("model access references missing client %d", access.ClientID)
		}
		if _, exists := snapshot.PoolsByID[access.ModelPoolID]; !exists {
			return Snapshot{}, fmt.Errorf("model access references missing pool %d", access.ModelPoolID)
		}
		if snapshot.Access[access.ClientID] == nil {
			snapshot.Access[access.ClientID] = make(map[int64]bool)
		}
		snapshot.Access[access.ClientID][access.ModelPoolID] = access.Enabled
	}
	for _, backend := range data.Backends {
		if _, exists := snapshot.PoolsByID[backend.ModelPoolID]; !exists {
			return Snapshot{}, fmt.Errorf("backend %d references missing pool %d", backend.ID, backend.ModelPoolID)
		}
		if _, exists := snapshot.BackendsByID[backend.ID]; exists {
			return Snapshot{}, fmt.Errorf("duplicate backend ID %d", backend.ID)
		}
		snapshot.BackendsByID[backend.ID] = backend
		snapshot.BackendsByPool[backend.ModelPoolID] = append(snapshot.BackendsByPool[backend.ModelPoolID], backend)
	}
	return snapshot, nil
}

// Backends returns a detached list of all configured backends, including disabled ones.
func (snapshot *Snapshot) Backends() []domain.Backend {
	values := make([]domain.Backend, 0, len(snapshot.BackendsByID))
	for _, backend := range snapshot.BackendsByID {
		values = append(values, backend)
	}
	return values
}
