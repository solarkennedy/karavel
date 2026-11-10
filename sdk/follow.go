package sdk

import (
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

// Codec says how one resource is found in the store and decoded.
type Codec[T any] struct {
	// Kind is the gateway's kind code (kube.KindPod, ...).
	Kind uint8
	// Prefix is the etcd key prefix of an opaque resource
	// ("/registry/replicasets/"); empty for a kind of its own.
	Prefix string
	// Match tells an opaque resource's bytes from every other opaque
	// object's (the ring names a key by interned id, not by string). Nil
	// for a kind of its own.
	Match func(b []byte) bool
	// Decode turns stored bytes into an object at a version.
	Decode func(b []byte, rv uint64) (*T, error)
	// Key is the object's "namespace/name" (or "name").
	Key func(*T) string
}

type id struct{ ns, name uint32 }

type item[T any] struct {
	obj *T
	rv  uint64
}

// Store is a typed copy of one resource, kept current by a Follower.
// Objects in it are shared: copy before changing one.
type Store[T any] struct {
	codec Codec[T]
	mu    sync.RWMutex
	byID  map[id]item[T]
	byKey map[string]*T
	// listed is the log index the store's list was taken at; records at
	// or below it are already in it.
	listed   uint64
	handlers []func(old, cur *T)
}

// NewStore registers a resource with the follower. Before Start only.
func NewStore[T any](f *Follower, codec Codec[T]) *Store[T] {
	s := &Store[T]{codec: codec, byID: map[id]item[T]{}, byKey: map[string]*T{}}
	f.stores = append(f.stores, s)
	return s
}

// OnChange registers a handler called in log order from the follower's
// goroutine: (nil, new) for an add, (old, new) for an update, (old, nil)
// for a delete. Handlers run after the store holds the change and must
// not block. Before Start only; the initial list is delivered as adds.
func (s *Store[T]) OnChange(h func(old, cur *T)) { s.handlers = append(s.handlers, h) }

// Get returns the object under a key, or nil.
func (s *Store[T]) Get(key string) *T {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.byKey[key]
}

func (s *Store[T]) Len() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.byKey)
}

// Each calls f on every object, under the store's read lock.
func (s *Store[T]) Each(f func(*T)) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	for _, o := range s.byKey {
		f(o)
	}
}

func (s *Store[T]) kind() uint8 { return s.codec.Kind }

func (s *Store[T]) set(i id, obj *T, rv uint64) {
	s.mu.Lock()
	old := s.byID[i]
	if old.obj != nil && old.rv >= rv {
		s.mu.Unlock()
		return
	}
	s.byID[i] = item[T]{obj, rv}
	s.byKey[s.codec.Key(obj)] = obj
	s.mu.Unlock()
	for _, h := range s.handlers {
		h(old.obj, obj)
	}
}

func (s *Store[T]) remove(i id, rv uint64) {
	s.mu.Lock()
	old, ok := s.byID[i]
	if !ok || old.rv >= rv {
		s.mu.Unlock()
		return
	}
	delete(s.byID, i)
	delete(s.byKey, s.codec.Key(old.obj))
	s.mu.Unlock()
	for _, h := range s.handlers {
		h(old.obj, nil)
	}
}

// load lists the resource and reads every entry. An entry whose slot has
// been reused since the list has a record above the list's index.
func (s *Store[T]) load(f *Follower) (uint64, error) {
	index, entries, err := f.c.List(s.codec.Kind, s.codec.Prefix)
	if err != nil {
		return 0, err
	}
	seen := make(map[id]bool, len(entries))
	for _, e := range entries {
		i := id{e.NsID, e.NameID}
		seen[i] = true
		if s.codec.Prefix != "" {
			f.opaque[e.NameID] = s
		}
		b, ok := f.c.Read(e.Offset, e.Seq)
		rv := e.RV
		if !ok {
			if f.c.InFile(e.Offset) {
				continue
			}
			var found bool
			if b, rv, found, err = f.c.Fetch(s.codec.Kind, e.NsID, e.NameID); err != nil {
				return 0, err
			} else if !found {
				continue
			}
		}
		obj, err := s.codec.Decode(b, rv)
		if err != nil {
			f.DecodeErrors.Add(1)
			continue
		}
		s.set(i, obj, rv)
	}
	// A relist: what the store holds and the list does not is gone.
	s.mu.RLock()
	var gone []id
	for i := range s.byID {
		if !seen[i] {
			gone = append(gone, i)
		}
	}
	s.mu.RUnlock()
	for _, i := range gone {
		s.remove(i, index)
	}
	s.listed = index
	return index, nil
}

func (s *Store[T]) apply(f *Follower, r *Record) error {
	if r.Index <= s.listed {
		return nil
	}
	i := id{r.NsID, r.NameID}
	if r.Op == OpDelete {
		s.remove(i, r.Index)
		return nil
	}
	b, ok := f.c.Read(r.Offset, r.Seq)
	rv := r.Index
	if !ok {
		if f.c.InFile(r.Offset) {
			// Replaced or deleted since: a later record carries that.
			f.Skipped.Add(1)
			return nil
		}
		var found bool
		var err error
		if b, rv, found, err = f.c.Fetch(r.Kind, r.NsID, r.NameID); err != nil {
			return err
		} else if !found {
			return nil
		}
	}
	obj, err := s.codec.Decode(b, rv)
	if err != nil {
		f.DecodeErrors.Add(1)
		return nil
	}
	s.set(i, obj, rv)
	return nil
}

func (s *Store[T]) match(b []byte) bool { return s.codec.Match != nil && s.codec.Match(b) }

type follower interface {
	kind() uint8
	load(*Follower) (uint64, error)
	apply(*Follower, *Record) error
	match([]byte) bool
}

// Follower keeps Stores current: it lists each resource once, then reads
// the watch ring in place, one goroutine, in log order.
type Follower struct {
	c      *Client
	stores []follower
	byKind [256][]follower
	// opaque: which store an opaque key belongs to, by interned name id
	// (nil: none of ours). Ids are never reused for another name.
	opaque map[uint32]follower

	mu      sync.Mutex
	cond    *sync.Cond
	applied uint64
	err     error

	Records      atomic.Uint64
	Skipped      atomic.Uint64
	DecodeErrors atomic.Uint64
	Relists      atomic.Uint64
}

func NewFollower(c *Client) *Follower {
	f := &Follower{c: c, opaque: map[uint32]follower{}}
	f.cond = sync.NewCond(&f.mu)
	return f
}

func (f *Follower) loadAll() (uint64, error) {
	next := ^uint64(0)
	for _, s := range f.stores {
		index, err := s.load(f)
		if err != nil {
			return 0, err
		}
		next = min(next, index+1)
	}
	return next, nil
}

// Start lists every registered store (handlers see the lists as adds)
// and then follows the ring on a goroutine of its own.
func (f *Follower) Start() error {
	for _, s := range f.stores {
		f.byKind[s.kind()] = append(f.byKind[s.kind()], s)
	}
	next, err := f.loadAll()
	if err != nil {
		return err
	}
	f.setApplied(next - 1)
	go f.run(next)
	return nil
}

func (f *Follower) setApplied(index uint64) {
	f.mu.Lock()
	f.applied = index
	f.mu.Unlock()
	f.cond.Broadcast()
}

func (f *Follower) fail(err error) {
	f.mu.Lock()
	f.err = err
	f.mu.Unlock()
	f.cond.Broadcast()
}

// WaitFor blocks until the stores reflect every operation up to a log
// index: after a Commit, waiting for its highest version makes the next
// read see the write. This is what stands in for a controller's
// expectations: there is no informer lag to guess at, there is an index.
func (f *Follower) WaitFor(index uint64) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	for f.applied < index && f.err == nil {
		f.cond.Wait()
	}
	return f.err
}

// Applied is the log index the stores are current to.
func (f *Follower) Applied() uint64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.applied
}

func (f *Follower) run(next uint64) {
	recs := make([]Record, 4096)
	for {
		n, err := f.c.ReadRing(next, recs)
		if err == ErrGone {
			// Fell off the ring: list again. Stores diff themselves.
			f.Relists.Add(1)
			if next, err = f.loadAll(); err != nil {
				f.fail(err)
				return
			}
			f.setApplied(next - 1)
			continue
		}
		if n == 0 {
			f.c.WaitRing(next, 100*time.Millisecond)
			continue
		}
		for i := range recs[:n] {
			r := &recs[i]
			if r.Index != next {
				f.fail(fmt.Errorf("karavel sdk: ring record %d where %d was expected", r.Index, next))
				return
			}
			next++
			if err := f.dispatch(r); err != nil {
				f.fail(err)
				return
			}
		}
		f.Records.Add(uint64(n))
		f.setApplied(next - 1)
	}
}

func (f *Follower) dispatch(r *Record) error {
	stores := f.byKind[r.Kind]
	if len(stores) == 0 {
		return nil
	}
	if f.isOpaque(stores) {
		s, known := f.opaque[r.NameID]
		if !known {
			if r.Op == OpDelete {
				return nil
			}
			b, ok := f.c.Read(r.Offset, r.Seq)
			if !ok && !f.c.InFile(r.Offset) {
				var err error
				if b, _, ok, err = f.c.Fetch(r.Kind, r.NsID, r.NameID); err != nil {
					return err
				}
			}
			if !ok {
				// Unclassified and already replaced: the next record of
				// this key classifies it.
				return nil
			}
			for _, cand := range stores {
				if cand.match(b) {
					s = cand
					break
				}
			}
			f.opaque[r.NameID] = s
		}
		if s == nil {
			return nil
		}
		return s.apply(f, r)
	}
	for _, s := range stores {
		if err := s.apply(f, r); err != nil {
			return err
		}
	}
	return nil
}

// isOpaque: stores of an opaque kind are told apart by Match.
func (f *Follower) isOpaque(stores []follower) bool {
	type matcher interface{ hasMatch() bool }
	m, ok := stores[0].(matcher)
	return ok && m.hasMatch()
}

func (s *Store[T]) hasMatch() bool { return s.codec.Match != nil }
