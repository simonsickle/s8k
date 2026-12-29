// Package dcte is etcd, backwards.
//
// etcd is a strongly consistent distributed key-value store that uses Raft to
// survive the loss of a minority of its members. dcte is a JSON file. Its
// quorum is one, every vote is unanimous, and leader elections are uncontested.
package dcte

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"sync"
	"syscall"
	"time"

	apiequality "k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/kubernetes/scheme"

	"github.com/simonsickle/s8k/internal/kinds"
	"github.com/simonsickle/s8k/internal/logs"
)

var log = logs.For("dcte")

// historyLen is how many past events a watch may resume from.
const historyLen = 8192

// Event is one change to one object.
type Event struct {
	Type watch.EventType
	Kind *kinds.Kind
	Obj  runtime.Object
	Old  runtime.Object // previous version, nil for ADDED
	RV   uint64
}

type entry struct {
	obj runtime.Object
	raw []byte
}

// Store holds the state of the world. Objects handed out by the Store are
// shared and MUST NOT be modified; use Update.
type Store struct {
	path string
	lock *os.File

	mu       sync.RWMutex
	rv       uint64
	data     map[string]map[string]entry // plural → ns/name → object
	history  []Event
	watchers map[*Watcher]struct{}
	bells    []chan struct{}

	flushMu  sync.Mutex
	flushed  *sync.Cond
	flushedV uint64 // resource version known to be on disk
	flushErr error
	kick     chan struct{}
	quit     chan struct{}
	done     chan struct{}
}

type file struct {
	Comment         string                       `json:"_"`
	ResourceVersion uint64                       `json:"resourceVersion"`
	Objects         map[string][]json.RawMessage `json:"objects"`
}

// ErrAnotherOne means another s8k already owns the data directory.
var ErrAnotherOne = errors.New("another s8k is already running here; two of them would be a cluster")

// Open loads the store from dir, creating it if necessary.
func Open(dir string) (*Store, error) {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}
	lock, err := os.OpenFile(filepath.Join(dir, "lock"), os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		lock.Close()
		return nil, ErrAnotherOne
	}
	s := &Store{
		path:     filepath.Join(dir, "dcte.json"),
		lock:     lock,
		data:     map[string]map[string]entry{},
		watchers: map[*Watcher]struct{}{},
		kick:     make(chan struct{}, 1),
		quit:     make(chan struct{}),
		done:     make(chan struct{}),
	}
	s.flushed = sync.NewCond(&s.flushMu)
	if err := s.load(); err != nil {
		lock.Close()
		return nil, err
	}
	go s.flusher()
	log.Printf("elected leader by 1 vote to 0; quorum is 1/1; %d objects at resourceVersion %d", s.count(), s.rv)
	return s, nil
}

// Close flushes and releases the store.
func (s *Store) Close() error {
	err := s.Sync()
	close(s.quit)
	<-s.done
	s.lock.Close()
	return err
}

func (s *Store) count() (n int) {
	for _, m := range s.data {
		n += len(m)
	}
	return n
}

func (s *Store) load() error {
	b, err := os.ReadFile(s.path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	var f file
	if err := json.Unmarshal(b, &f); err != nil {
		return fmt.Errorf("%s is corrupt, and it is the only copy: %w", s.path, err)
	}
	s.rv, s.flushedV = f.ResourceVersion, f.ResourceVersion
	dec := scheme.Codecs.UniversalDeserializer()
	for plural, objs := range f.Objects {
		m := map[string]entry{}
		for _, raw := range objs {
			obj, gvk, err := dec.Decode(raw, nil, nil)
			if err != nil {
				return fmt.Errorf("%s: decoding %s: %w", s.path, plural, err)
			}
			obj.GetObjectKind().SetGroupVersionKind(*gvk)
			acc, err := meta.Accessor(obj)
			if err != nil {
				return err
			}
			m[key(acc.GetNamespace(), acc.GetName())] = entry{obj, bytes.Clone(raw)}
		}
		s.data[plural] = m
	}
	return nil
}

func key(ns, name string) string { return ns + "/" + name }

// ResourceVersion is the store's current version.
func (s *Store) ResourceVersion() uint64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.rv
}

// Get returns one object. Do not modify it.
func (s *Store) Get(k *kinds.Kind, ns, name string) (runtime.Object, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	e, ok := s.data[k.Plural][key(ns, name)]
	if !ok {
		return nil, apierrors.NewNotFound(k.GR(), name)
	}
	return e.obj, nil
}

// List returns the objects of a kind, sorted by namespace and name, together
// with the version they were read at. An empty ns means every namespace.
func (s *Store) List(k *kinds.Kind, ns string) ([]runtime.Object, uint64) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.listLocked(k, ns), s.rv
}

func (s *Store) listLocked(k *kinds.Kind, ns string) []runtime.Object {
	m := s.data[k.Plural]
	ks := make([]string, 0, len(m))
	for id := range m {
		if ns == "" || (len(id) > len(ns) && id[:len(ns)] == ns && id[len(ns)] == '/') {
			ks = append(ks, id)
		}
	}
	sort.Strings(ks)
	out := make([]runtime.Object, len(ks))
	for i, id := range ks {
		out[i] = m[id].obj
	}
	return out
}

// Create stores a new object. The Store takes ownership of obj.
func (s *Store) Create(k *kinds.Kind, obj runtime.Object) (runtime.Object, error) {
	acc, err := meta.Accessor(obj)
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	id := key(acc.GetNamespace(), acc.GetName())
	if _, ok := s.data[k.Plural][id]; ok {
		return nil, apierrors.NewAlreadyExists(k.GR(), acc.GetName())
	}
	if err := s.putLocked(k, id, acc, obj); err != nil {
		return nil, err
	}
	s.emitLocked(Event{Type: watch.Added, Kind: k, Obj: obj, RV: s.rv})
	return obj, nil
}

// ErrNoChange may be returned by an Update function to leave the object alone.
var ErrNoChange = errors.New("no change")

// Update applies fn to a copy of the object and stores the result, atomically.
// Updates that change nothing are not recorded.
func (s *Store) Update(k *kinds.Kind, ns, name string, fn func(runtime.Object) (runtime.Object, error)) (runtime.Object, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	id := key(ns, name)
	old, ok := s.data[k.Plural][id]
	if !ok {
		return nil, apierrors.NewNotFound(k.GR(), name)
	}
	obj, err := fn(old.obj.DeepCopyObject())
	if errors.Is(err, ErrNoChange) {
		return old.obj, nil
	}
	if err != nil {
		return nil, err
	}
	oldAcc, _ := meta.Accessor(old.obj)
	acc, err := meta.Accessor(obj)
	if err != nil {
		return nil, err
	}
	// Identity is not up for debate.
	acc.SetName(oldAcc.GetName())
	acc.SetNamespace(oldAcc.GetNamespace())
	acc.SetUID(oldAcc.GetUID())
	acc.SetCreationTimestamp(oldAcc.GetCreationTimestamp())
	acc.SetResourceVersion(oldAcc.GetResourceVersion())
	obj.GetObjectKind().SetGroupVersionKind(k.GVK())
	if apiequality.Semantic.DeepEqual(old.obj, obj) {
		return old.obj, nil
	}
	if acc.GetDeletionTimestamp() != nil && len(acc.GetFinalizers()) == 0 && len(oldAcc.GetFinalizers()) > 0 {
		// That was the last finalizer.
		s.removeLocked(k, id, obj, old.obj)
		return obj, nil
	}
	if err := s.putLocked(k, id, acc, obj); err != nil {
		return nil, err
	}
	s.emitLocked(Event{Type: watch.Modified, Kind: k, Obj: obj, Old: old.obj, RV: s.rv})
	return obj, nil
}

// Remove deletes an object right now. If uid is non-empty it must match.
func (s *Store) Remove(k *kinds.Kind, ns, name string, uid string) (runtime.Object, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	id := key(ns, name)
	old, ok := s.data[k.Plural][id]
	if !ok {
		return nil, apierrors.NewNotFound(k.GR(), name)
	}
	acc, _ := meta.Accessor(old.obj)
	if uid != "" && string(acc.GetUID()) != uid {
		return nil, apierrors.NewConflict(k.GR(), name, fmt.Errorf("uid is %s, not %s", acc.GetUID(), uid))
	}
	gone := old.obj.DeepCopyObject()
	s.removeLocked(k, id, gone, old.obj)
	return gone, nil
}

func (s *Store) removeLocked(k *kinds.Kind, id string, obj, old runtime.Object) {
	delete(s.data[k.Plural], id)
	s.rv++
	if acc, err := meta.Accessor(obj); err == nil {
		acc.SetResourceVersion(strconv.FormatUint(s.rv, 10))
	}
	s.emitLocked(Event{Type: watch.Deleted, Kind: k, Obj: obj, Old: old, RV: s.rv})
}

func (s *Store) putLocked(k *kinds.Kind, id string, acc metav1.Object, obj runtime.Object) error {
	obj.GetObjectKind().SetGroupVersionKind(k.GVK())
	acc.SetResourceVersion(strconv.FormatUint(s.rv+1, 10))
	raw, err := json.Marshal(obj)
	if err != nil {
		return err
	}
	s.rv++
	if s.data[k.Plural] == nil {
		s.data[k.Plural] = map[string]entry{}
	}
	s.data[k.Plural][id] = entry{obj, raw}
	return nil
}

func (s *Store) emitLocked(ev Event) {
	s.history = append(s.history, ev)
	if len(s.history) > historyLen+historyLen/4 {
		s.history = append([]Event(nil), s.history[len(s.history)-historyLen:]...)
	}
	for w := range s.watchers {
		if !w.wants(ev) {
			continue
		}
		select {
		case w.ch <- ev:
		default: // too slow; hang up and let the client start over
			delete(s.watchers, w)
			close(w.ch)
		}
	}
	for _, b := range s.bells {
		select {
		case b <- struct{}{}:
		default:
		}
	}
	select {
	case s.kick <- struct{}{}:
	default:
	}
}

// Bell returns a channel that receives a value some time after any change.
// Rings are coalesced: one ring may stand for many changes.
func (s *Store) Bell() <-chan struct{} {
	ch := make(chan struct{}, 1)
	ch <- struct{}{}
	s.mu.Lock()
	s.bells = append(s.bells, ch)
	s.mu.Unlock()
	return ch
}

// Watcher receives events for one kind.
type Watcher struct {
	s    *Store
	kind *kinds.Kind
	ns   string
	ch   chan Event
}

func (w *Watcher) wants(ev Event) bool {
	if ev.Kind != w.kind {
		return false
	}
	if w.ns == "" {
		return true
	}
	acc, err := meta.Accessor(ev.Obj)
	return err == nil && acc.GetNamespace() == w.ns
}

// Events is closed when the watcher is stopped or falls too far behind.
func (w *Watcher) Events() <-chan Event { return w.ch }

// Stop ends the watch.
func (w *Watcher) Stop() {
	w.s.mu.Lock()
	defer w.s.mu.Unlock()
	if _, ok := w.s.watchers[w]; ok {
		delete(w.s.watchers, w)
		close(w.ch)
	}
}

// Watch streams changes after version rv. If rv is zero it first returns the
// current objects as the initial list.
func (s *Store) Watch(k *kinds.Kind, ns string, rv uint64) (*Watcher, []runtime.Object, uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	w := &Watcher{s: s, kind: k, ns: ns}
	var initial []runtime.Object
	var replay []Event
	if rv == 0 {
		initial = s.listLocked(k, ns)
	} else if rv < s.rv {
		// Everything after rv must still be in history. Every version bump
		// is exactly one event, so checking the oldest one is enough.
		if len(s.history) == 0 || s.history[0].RV > rv+1 {
			return nil, nil, 0, apierrors.NewResourceExpired(fmt.Sprintf("too old resource version: %d (%d)", rv, s.rv))
		}
		for _, ev := range s.history {
			if ev.RV > rv && w.wants(ev) {
				replay = append(replay, ev)
			}
		}
	}
	w.ch = make(chan Event, len(replay)+1024)
	for _, ev := range replay {
		w.ch <- ev
	}
	s.watchers[w] = struct{}{}
	return w, initial, s.rv, nil
}

// Sync blocks until every write made so far is on disk.
func (s *Store) Sync() error {
	want := s.ResourceVersion()
	s.flushMu.Lock()
	defer s.flushMu.Unlock()
	for s.flushedV < want && s.flushErr == nil {
		s.flushed.Wait()
	}
	return s.flushErr
}

// flusher is the replication protocol. It replicates RAM to the disk.
func (s *Store) flusher() {
	defer close(s.done)
	for {
		select {
		case <-s.quit:
			return
		case <-s.kick:
		}
		v, err := s.flush()
		s.flushMu.Lock()
		if err == nil {
			s.flushedV, s.flushErr = v, nil
		} else {
			s.flushErr = fmt.Errorf("dcte: writing the only copy of everything: %w", err)
		}
		s.flushed.Broadcast()
		s.flushMu.Unlock()
		if err != nil {
			log.Printf("flush failed: %v; will retry", err)
			time.AfterFunc(time.Second, func() {
				select {
				case s.kick <- struct{}{}:
				default:
				}
			})
		}
	}
}

func (s *Store) flush() (uint64, error) {
	s.mu.RLock()
	f := file{
		Comment:         "This is the entire control plane. Please do not lose it.",
		ResourceVersion: s.rv,
		Objects:         make(map[string][]json.RawMessage, len(s.data)),
	}
	for plural, m := range s.data {
		ids := make([]string, 0, len(m))
		for id := range m {
			ids = append(ids, id)
		}
		sort.Strings(ids)
		objs := make([]json.RawMessage, len(ids))
		for i, id := range ids {
			objs[i] = m[id].raw
		}
		f.Objects[plural] = objs
	}
	s.mu.RUnlock()

	b, err := json.Marshal(f)
	if err != nil {
		return 0, err
	}
	tmp := s.path + ".tmp"
	w, err := os.OpenFile(tmp, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return 0, err
	}
	if _, err := w.Write(b); err != nil {
		w.Close()
		return 0, err
	}
	if err := w.Sync(); err != nil {
		w.Close()
		return 0, err
	}
	if err := w.Close(); err != nil {
		return 0, err
	}
	if err := os.Rename(tmp, s.path); err != nil {
		return 0, err
	}
	if d, err := os.Open(filepath.Dir(s.path)); err == nil {
		d.Sync()
		d.Close()
	}
	return f.ResourceVersion, nil
}
