package slackclient

import (
	"context"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type trackingNetConn struct {
	net.Conn

	closed atomic.Int32
	ch     chan struct{}
}

func (c *trackingNetConn) Close() error {
	c.closed.Add(1)

	if c.ch != nil {
		select {
		case c.ch <- struct{}{}:
		default:
		}
	}

	return nil
}

func TestSuspendWatchdogLoop(t *testing.T) {
	var (
		clockMu sync.Mutex
		now     = time.Date(2026, 12, 24, 18, 0, 0, 0, time.UTC)
	)

	nowCalled := make(chan struct{}, 16)
	nowFn := func() time.Time {
		clockMu.Lock()
		cur := now
		clockMu.Unlock()

		nowCalled <- struct{}{}

		return cur
	}
	step := func(tickCh chan<- time.Time, d time.Duration) {
		clockMu.Lock()
		now = now.Add(d)
		cur := now
		clockMu.Unlock()

		tickCh <- cur

		<-nowCalled
	}

	c := New(Credentials{})
	c.connected.Store(true)
	c.wsConnected.Store(true)

	closeCh := make(chan struct{}, 4)
	conn1 := &trackingNetConn{ch: closeCh}
	c.setActiveWSConn(conn1)

	ctx, cancel := context.WithCancel(t.Context())
	tickCh := make(chan time.Time)
	done := make(chan struct{})

	go func() {
		defer close(done)

		c.runSuspendWatchdogLoop(ctx, tickCh, nowFn, suspendWatchdogInterval+suspendWatchdogDrift)
	}()

	// Wait for initial prevWall capture before advancing the fake clock.
	<-nowCalled

	// Normal tick (30s), boundary drift (45s), and backward NTP jump must not close conn.
	step(tickCh, 30*time.Second)
	step(tickCh, 45*time.Second)
	step(tickCh, -5*time.Minute)
	step(tickCh, 30*time.Second)

	if conn1.closed.Load() != 0 {
		t.Fatalf("expected 0 closes for normal/backward ticks, got %d", conn1.closed.Load())
	}

	// Forward jump >45s closes the active WebSocket net.Conn to trigger slack-go reconnect.
	step(tickCh, 2*time.Minute)

	select {
	case <-closeCh:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for suspend/resume socket close")
	}

	if conn1.closed.Load() != 1 {
		t.Fatalf("expected conn1 closed once, got %d", conn1.closed.Load())
	}

	// Subsequent jump while reconnect is in flight is deduplicated.
	step(tickCh, 2*time.Minute)

	if conn1.closed.Load() != 1 {
		t.Fatalf("expected conn1 still closed once, got %d", conn1.closed.Load())
	}

	// Jump while disconnected does not close a freshly tracked conn or leave guard set.
	conn2 := &trackingNetConn{ch: closeCh}

	c.SetWSConnected(false)
	c.setActiveWSConn(conn2)
	step(tickCh, 2*time.Minute)

	if conn2.closed.Load() != 0 {
		t.Fatalf("expected conn2 untouched while wsConnected=false, got %d", conn2.closed.Load())
	}

	// Once reconnected, a subsequent suspend/resume closes conn2.
	c.SetWSConnected(true)
	step(tickCh, 2*time.Minute)

	select {
	case <-closeCh:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for second suspend/resume socket close")
	}

	if conn2.closed.Load() != 1 {
		t.Fatalf("expected conn2 closed once, got %d", conn2.closed.Load())
	}

	cancel()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("suspend watchdog did not exit on context cancellation")
	}
}

func TestSuspendWatchdogLifecycleAndHookedDialer(t *testing.T) {
	c := New(Credentials{})
	c.startSuspendWatchdog()

	// Stopping via Disconnect and MarkAuthExpired must exit cleanly without hanging.
	err := c.Disconnect()
	if err != nil {
		t.Fatalf("unexpected Disconnect error: %v", err)
	}

	c.startSuspendWatchdog()
	c.MarkAuthExpired()

	c.watchdogMu.Lock()
	done := c.watchdogDone
	c.watchdogMu.Unlock()

	if done != nil {
		t.Fatal("expected watchdogDone cleared after MarkAuthExpired")
	}

	// Concurrent start/stop calls serialize cleanly without leaking watchdogs.
	var wg sync.WaitGroup

	for range 4 {
		wg.Go(func() {
			c.startSuspendWatchdog()
			c.stopSuspendWatchdog()
		})
	}

	wg.Wait()

	// restoreActiveWSConn restores when empty without overwriting a newer conn.
	connA := &trackingNetConn{}
	connB := &trackingNetConn{}

	c.clearActiveWSConn()
	c.restoreActiveWSConn(connA)

	if got := c.takeActiveWSConn(); got != connA {
		t.Fatalf("expected connA to be restored, got %#v", got)
	}

	c.setActiveWSConn(connB)
	c.restoreActiveWSConn(connA)

	if got := c.takeActiveWSConn(); got != connB {
		t.Fatalf("expected newer connB to be preserved, got %#v", got)
	}

	// Nil activeWSConn clears suspendResetInFlight safely.
	c.connected.Store(true)
	c.wsConnected.Store(true)
	c.handleSuspendResume(t.Context(), 2*time.Minute)

	if c.suspendResetInFlight.Load() {
		t.Fatal("suspendResetInFlight must be cleared when no activeWSConn is tracked")
	}

	// Hooked dialer invokes onDial with the newly dialed TCP connection.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()

	go func() {
		conn, acceptErr := ln.Accept()
		if acceptErr == nil {
			_ = conn.Close()
		}
	}()

	var dialed net.Conn

	d := newWebSocketDialerWithHook("", func(conn net.Conn) {
		dialed = conn
	})

	conn, err := d.NetDialContext(t.Context(), "tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	if dialed != conn {
		t.Fatal("expected onDial hook to receive dialed net.Conn")
	}
}
