package redsync

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/go-redsync/redsync/v4/redis"
)

func waitForDone(t *testing.T, locker *Locker, timeout time.Duration) {
	t.Helper()
	select {
	case <-locker.Done():
	case <-time.After(timeout):
		t.Fatalf("locker context was not cancelled within %s", timeout)
	}
}

func assertHeld(t *testing.T, locker *Locker) {
	t.Helper()
	select {
	case <-locker.Done():
		t.Fatalf("locker context was cancelled while lock should still be held: %v", locker.Err())
	default:
	}
	if err := locker.Err(); err != nil {
		t.Fatalf("expected nil error while held, got %v", err)
	}
}

// overwriteLock replaces the mutex value on n nodes with a foreign value,
// simulating the lock expiring and being acquired by another owner.
func overwriteLock(pools []redis.Pool, mutex *Mutex, n int) {
	for i := range n {
		conn, err := pools[i].Get(context.Background())
		if err != nil {
			panic(err)
		}
		if _, err := conn.Set(mutex.name, "foreign-owner-value"); err != nil {
			panic(err)
		}
		_ = conn.Close()
	}
}

func TestLockWatchHoldsLock(t *testing.T) {
	for k, v := range makeCases(8) {
		t.Run(k, func(t *testing.T) {
			rs := New(v.pools...)
			mutex := rs.NewMutex(k+"-watch-held",
				WithExpiry(2*time.Second),
			)

			locker, err := mutex.LockWatch(WatchOptions{
				CheckInterval:  100 * time.Millisecond,
				ExtendInterval: 200 * time.Millisecond,
			})
			if err != nil {
				t.Fatalf("LockWatch failed: %s", err)
			}

			time.Sleep(400 * time.Millisecond)
			assertHeld(t, locker)
			if !isAcquired(context.Background(), v.pools, mutex) {
				t.Fatalf("lock should still be acquired on a quorum")
			}

			if ok, err := locker.Unlock(); err != nil || !ok {
				t.Fatalf("unlock failed: ok=%v err=%v", ok, err)
			}
			select {
			case <-locker.Done():
			default:
				t.Fatalf("context should be cancelled after unlock")
			}

			// Repeated unlock must be a safe no-op.
			if ok, err := locker.Unlock(); err != nil || !ok {
				t.Fatalf("second unlock should be a no-op, got ok=%v err=%v", ok, err)
			}
		})
	}
}

func TestLockWatchDetectsLockLoss(t *testing.T) {
	for k, v := range makeCases(8) {
		t.Run(k, func(t *testing.T) {
			rs := New(v.pools...)
			mutex := rs.NewMutex(k+"-watch-lost",
				WithExpiry(time.Hour),
			)

			locker, err := mutex.LockWatch(WatchOptions{
				CheckInterval:  100 * time.Millisecond,
				ExtendInterval: -1, // fixed expiry; the foreign write is the loss signal
			})
			if err != nil {
				t.Fatalf("LockWatch failed: %s", err)
			}

			// Take over a quorum of nodes while the watchdog is running.
			overwriteLock(v.pools, mutex, mutex.quorum)

			waitForDone(t, locker, time.Second)
			if !errors.Is(locker.Err(), ErrLockLost) {
				t.Fatalf("expected ErrLockLost, got %v", locker.Err())
			}

			// Releasing after a confirmed loss must not delete the new
			// owner's keys.
			if _, err := locker.Unlock(); err != nil {
				t.Fatalf("unlock after loss should not error: %v", err)
			}
			foreign := getPoolValues(context.Background(), v.pools, mutex.name)
			heldByForeign := 0
			for _, value := range foreign {
				if value == "foreign-owner-value" {
					heldByForeign++
				}
			}
			if heldByForeign < mutex.quorum {
				t.Fatalf("foreign owner's keys were deleted; remaining=%d", heldByForeign)
			}
		})
	}
}

func TestLockerErrAfterUnlock(t *testing.T) {
	for k, v := range makeCases(4) {
		t.Run(k, func(t *testing.T) {
			rs := New(v.pools...)
			mutex := rs.NewMutex(k + "-watch-err")

			locker, err := mutex.LockWatch()
			if err != nil {
				t.Fatalf("LockWatch failed: %s", err)
			}
			if err := locker.Err(); err != nil {
				t.Fatalf("expected nil Err while held, got %v", err)
			}

			if _, err := locker.Unlock(); err != nil {
				t.Fatalf("unlock failed: %v", err)
			}
			if !errors.Is(locker.Err(), context.Canceled) {
				t.Fatalf("expected context.Canceled after unlock, got %v", locker.Err())
			}
		})
	}
}

func TestLockWatchToleratesMinorityFailures(t *testing.T) {
	for k, v := range makeCases(8) {
		t.Run(k, func(t *testing.T) {
			rs := New(v.pools...)
			mutex := rs.NewMutex(k+"-watch-minority",
				WithExpiry(time.Hour),
			)

			locker, err := mutex.LockWatch(WatchOptions{
				CheckInterval:  100 * time.Millisecond,
				ExtendInterval: -1,
			})
			if err != nil {
				t.Fatalf("LockWatch failed: %s", err)
			}
			defer locker.Unlock()

			// A minority of nodes disagreeing must not be treated as a loss.
			minority := mutex.quorum - 1
			overwriteLock(v.pools, mutex, minority)

			time.Sleep(500 * time.Millisecond)
			assertHeld(t, locker)
		})
	}
}

func TestLockWatchAutoExtends(t *testing.T) {
	for k, v := range makeCases(8) {
		t.Run(k, func(t *testing.T) {
			rs := New(v.pools...)
			mutex := rs.NewMutex(k+"-watch-extend",
				WithExpiry(time.Second),
			)

			locker, err := mutex.LockWatch(WatchOptions{
				CheckInterval:  100 * time.Millisecond,
				ExtendInterval: 300 * time.Millisecond,
			})
			if err != nil {
				t.Fatalf("LockWatch failed: %s", err)
			}
			defer locker.Unlock()

			// Live well past the original one-second expiry.
			time.Sleep(2 * time.Second)
			assertHeld(t, locker)
			if !isAcquired(context.Background(), v.pools, mutex) {
				t.Fatalf("auto-extension failed to keep the lock acquired")
			}
		})
	}
}

func TestTryLockWatch(t *testing.T) {
	for k, v := range makeCases(4) {
		t.Run(k, func(t *testing.T) {
			rs := New(v.pools...)
			key := k + "-watch-trylock"

			holder, err := rs.NewMutex(key, WithExpiry(time.Hour)).TryLockWatch()
			if err != nil {
				t.Fatalf("first TryLockWatch failed: %s", err)
			}
			defer holder.Unlock()

			_, err = rs.NewMutex(key).TryLockWatch()
			if err == nil {
				t.Fatalf("second TryLockWatch should fail while lock is held")
			}
		})
	}
}

func TestLockWatchContextCancellation(t *testing.T) {
	for k, v := range makeCases(4) {
		t.Run(k, func(t *testing.T) {
			rs := New(v.pools...)
			mutex := rs.NewMutex(k+"-watch-ctx", WithExpiry(time.Hour))

			ctx, cancel := context.WithCancel(context.Background())
			locker, err := mutex.LockWatchContext(ctx, WatchOptions{
				CheckInterval: 100 * time.Millisecond,
			})
			if err != nil {
				t.Fatalf("LockWatchContext failed: %s", err)
			}

			cancel()
			waitForDone(t, locker, time.Second)
		})
	}
}
