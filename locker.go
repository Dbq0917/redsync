package redsync

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/go-redsync/redsync/v4/redis"
)

const (
	// defaultCheckInterval is how often the watchdog verifies ownership. It is
	// derived from the lock expiry so checks stay well clear of the key TTL
	// while staying cheap relative to the work done under the lock.
	defaultCheckIntervalFactor = 0.25
	// defaultExtendInterval is how often the watchdog renews the lease. A lock
	// is refreshed several times before it could expire, so a single failed or
	// slow renewal never forces the business to stop.
	defaultExtendIntervalFactor = 0.5
)

// WatchOptions configures the background watchdog started by LockWatch and
// TryLockWatch. The zero value is valid: a nil interval falls back to a
// fraction of the mutex expiry, and auto-extension is enabled.
type WatchOptions struct {
	// CheckInterval is the period between ownership checks. If zero, it
	// defaults to a quarter of the mutex expiry. It must be strictly shorter
	// than the lock expiry; otherwise the lock could expire between checks.
	CheckInterval time.Duration

	// ExtendInterval is the period between automatic lease renewals. If zero,
	// it defaults to half of the mutex expiry. Set it to a negative value to
	// disable auto-extension and rely on the fixed lock expiry instead.
	ExtendInterval time.Duration
}

// Locker wraps an acquired Mutex and maintains its ownership in the
// background. Its Done channel is cancelled as soon as the lock is confirmed
// lost, allowing the business to wind down through normal context
// cancellation instead of polling Valid itself.
//
// A Locker is bound to a single acquisition: create a new one with
// LockWatch/TryLockWatch after calling Unlock. A Locker must not be copied
// after first use.
type Locker struct {
	mutex *Mutex

	// ctx is handed to the business and is cancelled on loss or release.
	ctx    context.Context
	cancel context.CancelFunc

	wg sync.WaitGroup

	mu       sync.RWMutex
	lastErr  error
	lastOK   time.Time
	released bool
	lost     bool
}

// LockWatch acquires m and starts a background watchdog that keeps verifying
// (and, by default, renewing) the lock. The returned Locker is ready to use
// once the error is nil.
func (m *Mutex) LockWatch(opts ...WatchOptions) (*Locker, error) {
	return m.LockWatchContext(context.Background(), opts...)
}

// TryLockWatch attempts to acquire m once and, on success, starts the
// background watchdog. It returns ErrFailed (or the underlying acquisition
// error) without retrying when the lock is already held elsewhere.
func (m *Mutex) TryLockWatch(opts ...WatchOptions) (*Locker, error) {
	return m.TryLockWatchContext(context.Background(), opts...)
}

// LockWatchContext is like LockWatch but honours ctx while acquiring the lock.
func (m *Mutex) LockWatchContext(ctx context.Context, opts ...WatchOptions) (*Locker, error) {
	return m.watch(ctx, false, opts...)
}

// TryLockWatchContext is like TryLockWatch but honours ctx while acquiring.
func (m *Mutex) TryLockWatchContext(ctx context.Context, opts ...WatchOptions) (*Locker, error) {
	return m.watch(ctx, true, opts...)
}

func (m *Mutex) watch(ctx context.Context, tryOnce bool, opts ...WatchOptions) (*Locker, error) {
	if ctx == nil {
		ctx = context.Background()
	}

	var err error
	if tryOnce {
		err = m.TryLockContext(ctx)
	} else {
		err = m.LockContext(ctx)
	}
	if err != nil {
		return nil, err
	}

	opt := WatchOptions{}
	if len(opts) > 0 {
		opt = opts[0]
	}

	watchCtx, cancel := context.WithCancel(ctx)
	locker := &Locker{
		mutex:  m,
		ctx:    watchCtx,
		cancel: cancel,
		lastOK: time.Now(),
	}

	checkInterval := opt.CheckInterval
	if checkInterval <= 0 {
		checkInterval = time.Duration(float64(m.expiry) * defaultCheckIntervalFactor)
	}
	extendInterval := opt.ExtendInterval
	if extendInterval == 0 {
		extendInterval = time.Duration(float64(m.expiry) * defaultExtendIntervalFactor)
	}

	locker.wg.Add(1)
	go locker.run(checkInterval, extendInterval)

	return locker, nil
}

// Done returns a channel that is closed when the lock has been lost or when
// the Locker is released. The channel is never closed while the lock is still
// considered held.
func (l *Locker) Done() <-chan struct{} {
	return l.ctx.Done()
}

// Context returns the cancellable context bound to lock ownership. It is
// cancelled at the same moment as Done, so it can be threaded into the
// business operations that must stop once the lock is lost.
func (l *Locker) Context() context.Context {
	return l.ctx
}

// Err returns nil while the lock is held. Once the watchdog confirms a loss it
// returns ErrLockLost (possibly wrapped with the node errors observed); after
// Unlock it returns context.Canceled.
func (l *Locker) Err() error {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.lastErr
}

// LastValid returns the time of the most recent successful ownership check.
// It lets callers tell a freshly verified lock apart from one whose checks
// have been failing on unreachable nodes.
func (l *Locker) LastValid() time.Time {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.lastOK
}

// Mutex returns the underlying mutex so existing helpers (Value, Until, Name)
// stay reachable. Callers must not call Lock/Unlock on it directly while the
// Locker is active; use the Locker's own methods instead.
func (l *Locker) Mutex() *Mutex {
	return l.mutex
}

// Unlock stops the watchdog and releases the lock. It is safe to call more
// than once: subsequent calls are no-ops. It returns the status reported by
// the underlying mutex unlock.
func (l *Locker) Unlock() (bool, error) {
	l.mu.Lock()
	if l.released {
		l.mu.Unlock()
		return true, nil
	}
	l.released = true
	l.mu.Unlock()

	l.cancel()
	l.wg.Wait()

	ok, err := true, error(nil)
	if !l.lost {
		// Use a fresh, uncancellable context: the business context is already
		// cancelled by the time we release. When the lock was provably lost,
		// the key belongs to a new owner (or no longer exists), so it is not
		// touched.
		ok, err = l.mutex.UnlockContext(context.Background())
	}

	l.mu.Lock()
	if l.lastErr == nil {
		l.lastErr = context.Canceled
	}
	l.mu.Unlock()

	return ok, err
}

// run is the watchdog loop. Ownership is checked on every tick and the lease
// is renewed on a slower cadence. A loss is only declared when a quorum of
// nodes explicitly reports that our value is gone; node errors are treated as
// inconclusive so a network hiccup cannot cancel healthy work.
func (l *Locker) run(checkInterval, extendInterval time.Duration) {
	defer l.wg.Done()

	checkTicker := time.NewTicker(checkInterval)
	defer checkTicker.Stop()

	var extendC <-chan time.Time
	if extendInterval > 0 {
		extendTicker := time.NewTicker(extendInterval)
		defer extendTicker.Stop()
		extendC = extendTicker.C
	}

	for {
		select {
		case <-l.ctx.Done():
			// The parent context was cancelled or the business called Unlock.
			return
		case <-extendC:
			// A failed renewal is not fatal: the next ownership check is the
			// source of truth, and the lease still has time left.
			if ok, _ := l.mutex.ExtendContext(context.Background()); ok {
				l.markOK()
			}
		case <-checkTicker.C:
			lost, err := l.checkOwnership()
			if lost {
				l.fail(err)
				return
			}
			if err == nil {
				l.markOK()
			}
		}
	}
}

// checkOwnership queries every node and decides whether the lock is provably
// lost. It returns lost=true only when at least quorum nodes definitively
// reject our value; nodes that cannot be reached are excluded from the verdict
// to avoid reacting to transient failures.
func (l *Locker) checkOwnership() (lost bool, err error) {
	m := l.mutex

	type result struct {
		held bool
		err  error
	}

	ch := make(chan result, len(m.pools))
	for _, pool := range m.pools {
		go func(pool redis.Pool) {
			held, err := m.valid(context.Background(), pool)
			ch <- result{held: held, err: err}
		}(pool)
	}

	var (
		rejectedN  int
		joinedErrs error
	)
	for range m.pools {
		r := <-ch
		switch {
		case r.err != nil:
			joinedErrs = errors.Join(joinedErrs, r.err)
		case r.held:
		default:
			rejectedN++
		}
	}

	if rejectedN >= m.quorum {
		return true, errors.Join(ErrLockLost, joinedErrs)
	}
	return false, joinedErrs
}

func (l *Locker) markOK() {
	l.mu.Lock()
	l.lastOK = time.Now()
	l.mu.Unlock()
}

func (l *Locker) fail(err error) {
	if err == nil {
		err = ErrLockLost
	}

	l.mu.Lock()
	l.lastErr = err
	l.lost = true
	l.mu.Unlock()

	l.cancel()
}
