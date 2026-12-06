package broker

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/muonoai/tether/cluster"
)

// The reaper deletes the keys of ended sessions that hold nothing: no will
// and no expiry, so no reclaim publishes anything from them and no resume
// takes anything from them. It deletes them at a capped rate rather than at
// once.
//
// When thousands of clients drop together (a load balancer restart, a
// network partition), deleting each key at its disconnect sends thousands of
// R3 deletes into the cell in the same instant, over the NATS connection the
// node's QoS 1 appends use too, and the clients still connected see the
// stall (cmd/tether-bench storm). Through the reaper a quiet node deletes at
// once, as before, and a node in a storm spreads the deletes out. Most of
// those keys never need deleting: a client that reconnects first takes its
// key from the queue, on this node (establish) or on another (onOwnedLost),
// and a delete that runs anyway only loses its CAS.
//
// A key in the queue still names this node as its owner with no disconnect
// time, so until it goes it reads as a live connection of this node: the
// cell's client list shows it as connected, and a CONNECT of the client
// elsewhere counts as a takeover against the tenant's connection limit. A
// kick or a delete from another node reaches this node, which deletes the
// key on the spot. A key that holds a will or an expiry is deleted at once,
// as before (deleteKey), so a dead node's keys are settled exactly as they
// were.

const (
	// defaultReapRate is how many keys one node's reaper deletes per second
	// once its burst is spent.
	defaultReapRate = 200
	// defaultReapBurst is how many keys it deletes back to back after a
	// quiet spell.
	defaultReapBurst = 50
	// reapSlots bounds the deletes it runs at once.
	reapSlots = 8
)

// reapEntry is one key waiting for the reaper: its revision when its
// session ended, and the session's epoch.
type reapEntry struct {
	tenantID, rawID string
	rev, epoch      uint64
}

// reaper is the node's queue of keys to delete (clusterreap.go).
type reaper struct {
	// reapMu guards reapPending, the keys waiting by namespaced client ID,
	// and reapQueue, their order. A client ID can sit in reapQueue more than
	// once (taken and queued again); only its first turn finds an entry.
	reapMu      sync.Mutex
	reapPending map[string]reapEntry
	reapQueue   []string
	reapHead    int

	reapWake           chan struct{}
	reapStop, reapDone chan struct{}

	// reapAdds tracks the deferKey goroutines, so Stop drains the queue
	// after the last session that ended in the shutdown has queued its key.
	reapAdds sync.WaitGroup

	// reapRate and reapBurst pace the deletes; tests may change them before
	// Start.
	reapRate  float64
	reapBurst int

	// reaped counts the keys the reaper deleted or found gone or moved, for
	// tests.
	reaped atomic.Uint64
}

func newReaper() reaper {
	return reaper{
		reapPending: make(map[string]reapEntry),
		reapWake:    make(chan struct{}, 1),
		reapRate:    defaultReapRate,
		reapBurst:   defaultReapBurst,
	}
}

// queueKey adds the key of nsID to the queue, replacing whatever entry of an
// earlier session it had.
func (r *reaper) queueKey(nsID string, e reapEntry) {
	r.reapMu.Lock()
	r.reapPending[nsID] = e
	r.reapQueue = append(r.reapQueue, nsID)
	r.reapMu.Unlock()

	select {
	case r.reapWake <- struct{}{}:
	default:
	}
}

// takeKey removes nsID's entry, if any, and returns it.
func (r *reaper) takeKey(nsID string) (reapEntry, bool) {
	r.reapMu.Lock()
	defer r.reapMu.Unlock()

	e, ok := r.reapPending[nsID]
	if ok {
		delete(r.reapPending, nsID)
	}

	return e, ok
}

// nextKey pops the next waiting key.
func (r *reaper) nextKey() (string, reapEntry, bool) {
	r.reapMu.Lock()
	defer r.reapMu.Unlock()

	for r.reapHead < len(r.reapQueue) {
		nsID := r.reapQueue[r.reapHead]
		r.reapQueue[r.reapHead] = ""
		r.reapHead++

		if e, ok := r.reapPending[nsID]; ok {
			delete(r.reapPending, nsID)
			r.compactLocked()

			return nsID, e, true
		}
	}

	r.reapQueue, r.reapHead = r.reapQueue[:0], 0

	return "", reapEntry{}, false
}

// waiting reports whether the queue holds a turn, live or stale.
func (r *reaper) waiting() bool {
	r.reapMu.Lock()
	defer r.reapMu.Unlock()

	return r.reapHead < len(r.reapQueue)
}

// compactLocked drops the consumed front of the queue once it is most of it.
func (r *reaper) compactLocked() {
	if r.reapHead >= 1024 && r.reapHead*2 >= len(r.reapQueue) {
		n := copy(r.reapQueue, r.reapQueue[r.reapHead:])
		clear(r.reapQueue[n:])
		r.reapQueue, r.reapHead = r.reapQueue[:n], 0
	}
}

// deferKey ends the key of s, a session that ended holding nothing,
// through the reaper, on its own goroutine: a write of the session may hold
// wmu. The session writes nothing more (done), and the key is queued at the
// revision of its last write.
func (b *Broker) deferKey(s *session) {
	b.cluster.reapAdds.Go(func() { b.queueSessionKey(s) })
}

func (b *Broker) queueSessionKey(s *session) {
	n := b.cluster

	s.wmu.Lock()
	s.done = true
	rev := s.rev
	s.wmu.Unlock()

	if n.fenced.Load() {
		// Ruling R31: the key stays for whoever reclaims it.
		return
	}

	n.queueKey(s.nsID, reapEntry{tenantID: s.tenantID, rawID: s.rawID, rev: rev, epoch: s.epoch.Load()})
}

// startReaper starts the reaper's loop. Called once, from startSessions.
func (b *Broker) startReaper() {
	n := b.cluster

	n.reapStop, n.reapDone = make(chan struct{}), make(chan struct{})

	go b.runReaper(n.reapStop, n.reapDone)
}

// stopReaper stops the loop and deletes what is left in the queue without
// pacing: the node is leaving, and a key left behind would wait for the cell
// to declare it dead. Called from stopSessions, before the connection
// closes.
func (b *Broker) stopReaper() {
	n := b.cluster

	if n.reapStop == nil {
		return
	}

	n.reapAdds.Wait()
	close(n.reapStop)
	<-n.reapDone
	n.reapStop = nil
}

// runReaper deletes the queued keys, up to reapSlots at once, paced as a
// token bucket: reapBurst back to back, then reapRate a second.
func (b *Broker) runReaper(stop <-chan struct{}, done chan<- struct{}) {
	n := b.cluster

	defer close(done)

	slots := make(chan struct{}, reapSlots)

	var wg sync.WaitGroup

	defer wg.Wait()

	reap := func(nsID string, e reapEntry) {
		slots <- struct{}{}

		wg.Go(func() {
			defer func() { <-slots }()

			b.reapKey(nsID, e)
		})
	}

	rate := n.reapRate
	if rate <= 0 {
		rate = defaultReapRate
	}

	interval := time.Duration(float64(time.Second) / rate)
	next := time.Now()

	for {
		if !n.waiting() {
			select {
			case <-stop:
				b.drainReaper(reap)

				return
			case <-n.reapWake:
				continue
			}
		}

		now := time.Now()
		if floor := now.Add(-time.Duration(n.reapBurst) * interval); next.Before(floor) {
			next = floor
		}

		if wait := next.Sub(now); wait > 0 {
			select {
			case <-stop:
				b.drainReaper(reap)

				return
			case <-time.After(wait):
			}
		}

		nsID, e, ok := n.nextKey()
		if !ok {
			continue
		}

		next = next.Add(interval)

		reap(nsID, e)
	}
}

// drainReaper hands every key still queued to reap.
func (b *Broker) drainReaper(reap func(string, reapEntry)) {
	for {
		nsID, e, ok := b.cluster.nextKey()
		if !ok {
			return
		}

		reap(nsID, e)
	}
}

// reapNow deletes nsID's key at once if it waits in the queue: a kick or a
// delete from another node is waiting on it.
func (b *Broker) reapNow(nsID string) {
	n := b.cluster

	e, ok := n.takeKey(nsID)
	if ok && !n.goLive(func() { b.reapKey(nsID, e) }) {
		// Stop has begun: the reaper's drain deletes it.
		n.queueKey(nsID, e)
	}
}

// reapKey deletes one queued key at the revision its session left it. A
// lost CAS means the key moved (the client connected again, or a reclaim
// settled it): nothing to do.
func (b *Broker) reapKey(nsID string, e reapEntry) {
	n := b.cluster

	if n.fenced.Load() {
		// Ruling R31: the key stays for whoever reclaims it.
		return
	}

	ctx, cancel := context.WithTimeout(context.Background(), sessionWriteWait)
	defer cancel()

	err := n.Sessions.Delete(ctx, e.tenantID, e.rawID, e.rev)
	if err != nil && !errors.Is(err, cluster.ErrLostCAS) {
		n.log.Warn("tether: session key not deleted", slog.String("client", nsID), slog.Any("error", err))

		return
	}

	n.reaped.Add(1)
	n.clearNoWill(nsID, e.epoch)
}
