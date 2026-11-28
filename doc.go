// Package redsync provides a Redis-based distributed mutual exclusion lock implementation as described in the post http://redis.io/topics/distlock.
//
// Values containing the types defined in this package should not be copied.
//
// In addition to the basic Mutex, Mutex.LockWatch and Mutex.TryLockWatch
// return a Locker whose background watchdog maintains lock ownership and
// cancels its context once the lock is provably lost, removing the need for
// callers to poll Mutex.Valid themselves.
package redsync
