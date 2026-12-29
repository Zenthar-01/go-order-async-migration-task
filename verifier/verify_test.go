package ordersvc_test

import (
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	ordersvc "ordersvc"
)

// fakeDownstream is a deterministic in-memory inventory service. It counts
// successful effects separately from attempts and can be told to fail the
// next N calls for a given order, or every call for a given order.
type expectedOrder struct {
	sku string
	qty int
}

type fakeDownstream struct {
	mu           sync.Mutex
	expected     map[string]expectedOrder
	reservedNow  map[string]bool
	badCalls     int
	reserveOK    map[string]int
	releaseOK    map[string]int
	reserveCalls int
	releaseCalls int
	failNext     map[string]int
	alwaysFail   map[string]bool
	failRelease  map[string]int
}

func newFake() *fakeDownstream {
	return &fakeDownstream{
		expected:    make(map[string]expectedOrder),
		reservedNow: make(map[string]bool),
		reserveOK:   make(map[string]int),
		releaseOK:   make(map[string]int),
		failNext:    make(map[string]int),
		alwaysFail:  make(map[string]bool),
		failRelease: make(map[string]int),
	}
}

// expect registers the SKU and quantity a reservation for this order must
// carry. The first registration wins, so a conflicting duplicate create
// cannot rewrite the expectation.
func (f *fakeDownstream) expect(orderID, sku string, qty int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, ok := f.expected[orderID]; !ok {
		f.expected[orderID] = expectedOrder{sku: sku, qty: qty}
	}
}

func (f *fakeDownstream) Reserve(orderID, sku string, qty int) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.reserveCalls++
	// Argument validation: a reservation must carry the order's own SKU
	// and quantity. Corrupted or hardcoded arguments are rejected and
	// never counted as a successful reservation.
	exp, known := f.expected[orderID]
	if !known || exp.sku != sku || exp.qty != qty {
		f.badCalls++
		return errors.New("reserve arguments do not match order")
	}
	if f.alwaysFail[orderID] {
		return errors.New("downstream unavailable")
	}
	if f.failNext[orderID] > 0 {
		f.failNext[orderID]--
		return errors.New("downstream unavailable")
	}
	f.reserveOK[orderID]++
	f.reservedNow[orderID] = true
	return nil
}

func (f *fakeDownstream) Release(orderID string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.releaseCalls++
	// Release is only valid for a known order with a live reservation.
	if _, known := f.expected[orderID]; !known || !f.reservedNow[orderID] {
		f.badCalls++
		return errors.New("release without a live reservation")
	}
	if f.failRelease[orderID] > 0 {
		f.failRelease[orderID]--
		return errors.New("downstream unavailable")
	}
	f.releaseOK[orderID]++
	f.reservedNow[orderID] = false
	return nil
}

func (f *fakeDownstream) reserves(id string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.reserveOK[id]
}
func (f *fakeDownstream) releases(id string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.releaseOK[id]
}

// badCallCount counts downstream calls that violated the contract:
// Reserve with arguments not matching the order, or Release for an order
// with no live reservation. A correct implementation must keep this at
// zero in every scenario (task.md goal 7).
func (f *fakeDownstream) badCallCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.badCalls
}

func (f *fakeDownstream) reserveCallCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.reserveCalls
}

func (f *fakeDownstream) releaseCallCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.releaseCalls
}

func assertNoBadCalls(t *testing.T, f *fakeDownstream) {
	t.Helper()
	if n := f.badCallCount(); n != 0 {
		t.Fatalf("downstream contract violated: %d bad calls (wrong Reserve arguments or Release without a live reservation)", n)
	}
}

// createOrder registers the expected downstream arguments, then creates.
func createOrder(t *testing.T, s *ordersvc.Service, f *fakeDownstream, id, sku string, qty int) (ordersvc.Order, error) {
	t.Helper()
	f.expect(id, sku, qty)
	return s.CreateOrder(id, sku, qty)
}

// --- Existing behavior that must be preserved ---

func TestVerifyValidationRejectsBadInput(t *testing.T) {
	f := newFake()
	s := ordersvc.New(f)
	for _, tc := range []struct {
		id, sku string
		qty     int
	}{
		{"", "SKU-1", 1}, {"o1", "", 1}, {"o1", "SKU-1", 0}, {"o1", "SKU-1", -2},
	} {
		if _, err := createOrder(t, s, f, tc.id, tc.sku, tc.qty); err == nil {
			t.Fatalf("CreateOrder(%q,%q,%d) should fail", tc.id, tc.sku, tc.qty)
		}
	}
	if f.reserveCalls != 0 || s.PendingCount() != 0 {
		t.Fatalf("invalid input must not reach downstream or outbox: calls=%d pending=%d", f.reserveCalls, s.PendingCount())
	}
}

func TestVerifyGetUnknownOrder(t *testing.T) {
	s := ordersvc.New(newFake())
	if _, ok := s.GetOrder("nope"); ok {
		t.Fatal("unknown order should not be found")
	}
}

func TestVerifyCancelUnknownOrderFails(t *testing.T) {
	s := ordersvc.New(newFake())
	if _, err := s.CancelOrder("nope"); err == nil {
		t.Fatal("cancelling unknown order should fail")
	}
}

// --- Round 1: synchronous calls migrated to async outbox + consumer ---

func TestVerifyCreateDoesNotCallDownstreamSynchronously(t *testing.T) {
	f := newFake()
	s := ordersvc.New(f)
	order, err := createOrder(t, s, f, "o1", "SKU-1", 2)
	if err != nil {
		t.Fatal(err)
	}
	if f.reserveCalls != 0 {
		t.Fatalf("downstream called on request path: %d calls", f.reserveCalls)
	}
	if order.Status != ordersvc.StatusPending {
		t.Fatalf("new order should be pending, got %q", order.Status)
	}
	if s.PendingCount() != 1 {
		t.Fatalf("expected 1 pending event, got %d", s.PendingCount())
	}
}

func TestVerifyProcessPendingConfirmsOrder(t *testing.T) {
	f := newFake()
	s := ordersvc.New(f)
	if _, err := createOrder(t, s, f, "o1", "SKU-1", 2); err != nil {
		t.Fatal(err)
	}
	if n := s.ProcessPending(); n != 1 {
		t.Fatalf("expected 1 processed, got %d", n)
	}
	order, _ := s.GetOrder("o1")
	if order.Status != ordersvc.StatusConfirmed {
		t.Fatalf("order should be confirmed, got %q", order.Status)
	}
	if f.reserves("o1") != 1 || s.PendingCount() != 0 {
		t.Fatalf("reserves=%d pending=%d", f.reserves("o1"), s.PendingCount())
	}
}

func TestVerifyDownstreamOutageDoesNotBlockCreate(t *testing.T) {
	f := newFake()
	f.alwaysFail["o1"] = true
	s := ordersvc.New(f)
	if _, err := createOrder(t, s, f, "o1", "SKU-1", 1); err != nil {
		t.Fatalf("create must succeed during downstream outage: %v", err)
	}
	s.ProcessPending()
	order, _ := s.GetOrder("o1")
	// Either the event is retained pending for a later round, or an
	// in-call retry policy already exhausted its 3 attempts and
	// dead-lettered it. What must not happen: a lost event with the
	// order neither pending nor failed, or a phantom reservation.
	switch order.Status {
	case ordersvc.StatusPending:
		if s.PendingCount() != 1 {
			t.Fatalf("event must be retained for retry, pending=%d", s.PendingCount())
		}
	case ordersvc.StatusFailed:
		if s.PendingCount() != 0 || len(s.DeadLetters()) != 1 {
			t.Fatalf("dead-lettered outage: pending=%d dead=%d", s.PendingCount(), len(s.DeadLetters()))
		}
	default:
		t.Fatalf("unexpected status during outage: %q", order.Status)
	}
	if f.reserves("o1") != 0 {
		t.Fatalf("no reservation during outage, got %d", f.reserves("o1"))
	}
}

func TestVerifyRetryAfterRecoveryConfirmsOnce(t *testing.T) {
	f := newFake()
	f.failNext["o1"] = 2
	s := ordersvc.New(f)
	if _, err := createOrder(t, s, f, "o1", "SKU-1", 1); err != nil {
		t.Fatal(err)
	}
	// Step-wise and in-call retry policies reach confirmation at
	// different calls; only the end state is contractual.
	for i := 0; i < 3; i++ {
		s.ProcessPending()
	}
	order, _ := s.GetOrder("o1")
	if order.Status != ordersvc.StatusConfirmed {
		t.Fatalf("confirmed after recovery, got %q", order.Status)
	}
	if f.reserves("o1") != 1 {
		t.Fatalf("exactly one successful reservation, got %d", f.reserves("o1"))
	}
}

func TestVerifyPendingEventsInCreationOrder(t *testing.T) {
	f := newFake()
	s := ordersvc.New(f)
	for _, id := range []string{"o1", "o2", "o3"} {
		if _, err := createOrder(t, s, f, id, "SKU-1", 1); err != nil {
			t.Fatal(err)
		}
	}
	events := s.PendingEvents()
	if len(events) != 3 || events[0].OrderID != "o1" || events[1].OrderID != "o2" || events[2].OrderID != "o3" {
		t.Fatalf("pending events out of order: %+v", events)
	}
}

func TestVerifyProcessPendingIdempotentWhenEmpty(t *testing.T) {
	f := newFake()
	s := ordersvc.New(f)
	if _, err := createOrder(t, s, f, "o1", "SKU-1", 1); err != nil {
		t.Fatal(err)
	}
	s.ProcessPending()
	if n := s.ProcessPending(); n != 0 {
		t.Fatalf("second ProcessPending should process 0, got %d", n)
	}
	if f.reserves("o1") != 1 {
		t.Fatalf("reserves=%d", f.reserves("o1"))
	}
}

// --- Round 2 feedback: duplicates, ordering, poison messages ---

func TestVerifyDuplicateCreateIsIdempotent(t *testing.T) {
	f := newFake()
	s := ordersvc.New(f)
	first, err := createOrder(t, s, f, "o1", "SKU-1", 2)
	if err != nil {
		t.Fatal(err)
	}
	second, err := createOrder(t, s, f, "o1", "SKU-1", 2)
	if err != nil {
		t.Fatal(err)
	}
	if first != second {
		t.Fatalf("duplicate create should return same order: %+v vs %+v", first, second)
	}
	if s.PendingCount() != 1 {
		t.Fatalf("duplicate create must not add an event, pending=%d", s.PendingCount())
	}
	s.ProcessPending()
	if f.reserves("o1") != 1 {
		t.Fatalf("exactly one reservation, got %d", f.reserves("o1"))
	}
}

func TestVerifyDuplicateCreateWithDifferentParamsConflicts(t *testing.T) {
	f := newFake()
	s := ordersvc.New(f)
	if _, err := createOrder(t, s, f, "o1", "SKU-1", 2); err != nil {
		t.Fatal(err)
	}
	if _, err := createOrder(t, s, f, "o1", "SKU-2", 2); err == nil {
		t.Fatal("same id with different sku should conflict")
	}
	if _, err := createOrder(t, s, f, "o1", "SKU-1", 3); err == nil {
		t.Fatal("same id with different qty should conflict")
	}
	// The conflict must be detected locally: creating (and conflicting)
	// never calls downstream on the request path. (The legacy sync
	// service only "conflicts" because the downstream rejects the
	// mismatched arguments, which this assertion exposes.)
	if f.reserveCallCount() != 0 || f.releaseCallCount() != 0 {
		t.Fatalf("create/conflict must not call downstream: reserveCalls=%d releaseCalls=%d", f.reserveCallCount(), f.releaseCallCount())
	}
	assertNoBadCalls(t, f)
	s.ProcessPending()
	order, _ := s.GetOrder("o1")
	if order.Status != ordersvc.StatusConfirmed || order.SKU != "SKU-1" || order.Qty != 2 || f.reserves("o1") != 1 {
		t.Fatalf("original order must confirm once with original params: %+v reserves=%d", order, f.reserves("o1"))
	}
	assertNoBadCalls(t, f)
}

func TestVerifyDuplicateDeliveryIsIdempotent(t *testing.T) {
	f := newFake()
	s := ordersvc.New(f)
	if _, err := createOrder(t, s, f, "o1", "SKU-1", 1); err != nil {
		t.Fatal(err)
	}
	events := s.PendingEvents()
	if len(events) != 1 {
		t.Fatalf("expected 1 event, got %d", len(events))
	}
	// At-least-once delivery: the same event arrives three times.
	for i := 0; i < 3; i++ {
		if err := s.HandleEvent(events[0]); err != nil {
			t.Fatal(err)
		}
	}
	if f.reserves("o1") != 1 {
		t.Fatalf("duplicate delivery reserved %d times", f.reserves("o1"))
	}
	order, _ := s.GetOrder("o1")
	if order.Status != ordersvc.StatusConfirmed {
		t.Fatalf("order confirmed, got %q", order.Status)
	}
	assertNoBadCalls(t, f)
}

func TestVerifyCancelConfirmedOrderReleasesOnce(t *testing.T) {
	f := newFake()
	s := ordersvc.New(f)
	if _, err := createOrder(t, s, f, "o1", "SKU-1", 1); err != nil {
		t.Fatal(err)
	}
	s.ProcessPending()
	if _, err := s.CancelOrder("o1"); err != nil {
		t.Fatal(err)
	}
	// Cancellation is asynchronous too: CancelOrder must not call
	// Release on the request path (fake-async cancel).
	if f.releaseCallCount() != 0 {
		t.Fatalf("CancelOrder called downstream synchronously: %d release calls before ProcessPending", f.releaseCallCount())
	}
	if n := s.ProcessPending(); n != 1 {
		t.Fatalf("cancel round must count the applied cancel event: n=%d", n)
	}
	order, _ := s.GetOrder("o1")
	if order.Status != ordersvc.StatusCancelled {
		t.Fatalf("cancelled, got %q", order.Status)
	}
	if f.reserves("o1") != 1 || f.releases("o1") != 1 {
		t.Fatalf("reserves=%d releases=%d", f.reserves("o1"), f.releases("o1"))
	}
	assertNoBadCalls(t, f)
}

func TestVerifyDuplicateCancelIsIdempotent(t *testing.T) {
	f := newFake()
	s := ordersvc.New(f)
	if _, err := createOrder(t, s, f, "o1", "SKU-1", 1); err != nil {
		t.Fatal(err)
	}
	s.ProcessPending()
	if _, err := s.CancelOrder("o1"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.CancelOrder("o1"); err != nil {
		t.Fatal(err)
	}
	if f.releaseCallCount() != 0 {
		t.Fatalf("CancelOrder called downstream synchronously: %d release calls", f.releaseCallCount())
	}
	s.ProcessPending()
	if f.releases("o1") != 1 {
		t.Fatalf("duplicate cancel released %d times", f.releases("o1"))
	}
	// Duplicate cancel after the outbox has drained is still a no-op:
	// no new event, no second release.
	releaseCalls := f.releaseCallCount()
	if _, err := s.CancelOrder("o1"); err != nil {
		t.Fatal(err)
	}
	if s.PendingCount() != 0 {
		t.Fatalf("duplicate cancel after drain added an event, pending=%d", s.PendingCount())
	}
	if n := s.ProcessPending(); n != 0 {
		t.Fatalf("duplicate cancel after drain processed %d events", n)
	}
	if f.releases("o1") != 1 || f.releaseCallCount() != releaseCalls {
		t.Fatalf("duplicate cancel after drain released again: releases=%d releaseCalls=%d want %d", f.releases("o1"), f.releaseCallCount(), releaseCalls)
	}
	assertNoBadCalls(t, f)
}

func TestVerifyCancelBeforeProcessingNetsZero(t *testing.T) {
	f := newFake()
	s := ordersvc.New(f)
	if _, err := createOrder(t, s, f, "o1", "SKU-1", 1); err != nil {
		t.Fatal(err)
	}
	if _, err := s.CancelOrder("o1"); err != nil {
		t.Fatal(err)
	}
	if f.releaseCallCount() != 0 {
		t.Fatalf("CancelOrder called downstream synchronously: %d release calls", f.releaseCallCount())
	}
	s.ProcessPending()
	order, _ := s.GetOrder("o1")
	if order.Status != ordersvc.StatusCancelled {
		t.Fatalf("cancelled, got %q", order.Status)
	}
	assertNoBadCalls(t, f)
	if f.reserves("o1") != f.releases("o1") {
		t.Fatalf("downstream effects must net to zero: reserves=%d releases=%d", f.reserves("o1"), f.releases("o1"))
	}
	if s.PendingCount() != 0 {
		t.Fatalf("pending=%d", s.PendingCount())
	}
}

func TestVerifyOutOfOrderDeliveryStillConsistent(t *testing.T) {
	f := newFake()
	s := ordersvc.New(f)
	if _, err := createOrder(t, s, f, "o1", "SKU-1", 1); err != nil {
		t.Fatal(err)
	}
	if _, err := s.CancelOrder("o1"); err != nil {
		t.Fatal(err)
	}
	if f.releaseCallCount() != 0 {
		t.Fatalf("CancelOrder called downstream synchronously: %d release calls", f.releaseCallCount())
	}
	events := s.PendingEvents()
	if len(events) == 2 {
		// Cancel (seq 2) is delivered before create (seq 1). Buffering
		// consumers return nil; NACK-style consumers return an error and
		// rely on redelivery after the predecessor lands. Both are
		// acceptable, so redeliver the cancel after the create either way.
		// A consumer with no out-of-order protection that blindly calls
		// Release for a not-yet-reserved order is caught by badCalls.
		_ = s.HandleEvent(events[1])
		assertNoBadCalls(t, f)
		if err := s.HandleEvent(events[0]); err != nil {
			t.Fatal(err)
		}
		if err := s.HandleEvent(events[1]); err != nil {
			t.Fatal(err)
		}
	} else {
		// Outbox compaction: cancelling a not-yet-sent order removed the
		// unsent create event locally. Drive whatever remains.
		s.ProcessPending()
	}
	order, _ := s.GetOrder("o1")
	if order.Status != ordersvc.StatusCancelled {
		t.Fatalf("cancelled, got %q", order.Status)
	}
	if f.reserves("o1") > 1 || f.reserves("o1") != f.releases("o1") {
		t.Fatalf("effects must net to zero at most once: reserves=%d releases=%d", f.reserves("o1"), f.releases("o1"))
	}
	assertNoBadCalls(t, f)

	// Explicit out-of-order delivery on a separate order that was NOT
	// cancelled through the API, so outbox compaction cannot mask a
	// broken HandleEvent. The cancel event (seq 2) is constructed and
	// delivered before the create event (seq 1) from PendingEvents.
	if _, err := createOrder(t, s, f, "o2", "SKU-1", 1); err != nil {
		t.Fatal(err)
	}
	var createEv ordersvc.Event
	found := false
	for _, e := range s.PendingEvents() {
		if e.OrderID == "o2" && e.Type == ordersvc.EventOrderCreated {
			createEv = e
			found = true
		}
	}
	if !found {
		t.Fatalf("create event for o2 not pending: %+v", s.PendingEvents())
	}
	cancelEv := ordersvc.Event{
		ID: "o2:2", OrderID: "o2", SKU: "SKU-1", Qty: 1,
		Type: ordersvc.EventOrderCancelled, Seq: createEv.Seq + 1,
	}
	// Deliver cancel first. Buffering consumers return nil and must
	// apply it once the create lands, without redelivery; NACK-style
	// consumers return an error and get one redelivery after the
	// create. Silently dropping the out-of-order event (returning nil
	// and forgetting it) leaves the reservation unreleased and fails.
	nackErr := s.HandleEvent(cancelEv)
	assertNoBadCalls(t, f)
	if err := s.HandleEvent(createEv); err != nil {
		t.Fatal(err)
	}
	if nackErr != nil {
		if err := s.HandleEvent(cancelEv); err != nil {
			t.Fatal(err)
		}
	}
	// Net zero, each at most once: reserve-then-release (1/1) and
	// tombstone (0/0, cancel recorded first so the create never
	// reserves) are both correct. Dropping the out-of-order cancel
	// leaves reserves=1, releases=0 and a confirmed order, and fails.
	if f.reserves("o2") > 1 || f.reserves("o2") != f.releases("o2") {
		t.Fatalf("out-of-order effects must net to zero at most once: reserves=%d releases=%d", f.reserves("o2"), f.releases("o2"))
	}
	o2, _ := s.GetOrder("o2")
	if o2.Status != ordersvc.StatusCancelled {
		t.Fatalf("out-of-order order must end cancelled, got %q", o2.Status)
	}
	assertNoBadCalls(t, f)
}

func TestVerifyPoisonMessageDeadLettersAndFailsOrder(t *testing.T) {
	f := newFake()
	f.alwaysFail["bad"] = true
	s := ordersvc.New(f)
	if _, err := createOrder(t, s, f, "bad", "SKU-1", 1); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		if n := s.ProcessPending(); n != 0 {
			t.Fatalf("failed/dead-lettered event must not count as processed: n=%d", n)
		}
	}
	// Exactly 3 downstream attempts in total: fewer means the retry
	// budget was cut short, more means it was exceeded.
	if f.reserveCallCount() != 3 {
		t.Fatalf("poison event must be attempted exactly 3 times, got %d reserve calls", f.reserveCallCount())
	}
	s.ProcessPending()
	if f.reserveCallCount() != 3 {
		t.Fatalf("dead-lettered event must not be retried, reserve calls=%d", f.reserveCallCount())
	}
	assertNoBadCalls(t, f)
	order, _ := s.GetOrder("bad")
	if order.Status != ordersvc.StatusFailed {
		t.Fatalf("poison order should fail after retries, got %q", order.Status)
	}
	dead := s.DeadLetters()
	if len(dead) != 1 || dead[0].OrderID != "bad" {
		t.Fatalf("expected 1 dead letter for bad, got %+v", dead)
	}
	if s.PendingCount() != 0 {
		t.Fatalf("pending=%d", s.PendingCount())
	}
}

func TestVerifyPoisonMessageDoesNotBlockOtherOrders(t *testing.T) {
	f := newFake()
	f.alwaysFail["bad"] = true
	s := ordersvc.New(f)
	if _, err := createOrder(t, s, f, "bad", "SKU-1", 1); err != nil {
		t.Fatal(err)
	}
	if _, err := createOrder(t, s, f, "good", "SKU-1", 1); err != nil {
		t.Fatal(err)
	}
	if n := s.ProcessPending(); n != 1 {
		t.Fatalf("only the good order applied; failed poison must not count: n=%d", n)
	}
	good, _ := s.GetOrder("good")
	if good.Status != ordersvc.StatusConfirmed {
		t.Fatalf("good order must not be blocked by poison message, got %q", good.Status)
	}
	if f.reserves("good") != 1 {
		t.Fatalf("reserves(good)=%d", f.reserves("good"))
	}
	assertNoBadCalls(t, f)
}

func TestVerifyReleaseFailureRetries(t *testing.T) {
	f := newFake()
	s := ordersvc.New(f)
	if _, err := createOrder(t, s, f, "o1", "SKU-1", 1); err != nil {
		t.Fatal(err)
	}
	s.ProcessPending()
	// Release fails twice and succeeds on the third attempt: this pins
	// the retry budget at exactly 3 (a budget of 2 would dead-letter
	// instead of succeeding).
	f.mu.Lock()
	f.failRelease["o1"] = 2
	f.mu.Unlock()
	if _, err := s.CancelOrder("o1"); err != nil {
		t.Fatal(err)
	}
	if f.releaseCallCount() != 0 {
		t.Fatalf("CancelOrder called downstream synchronously: %d release calls", f.releaseCallCount())
	}
	for i := 0; i < 3; i++ {
		s.ProcessPending()
	}
	if f.releases("o1") != 1 || s.PendingCount() != 0 {
		t.Fatalf("release should succeed on third attempt: releases=%d pending=%d", f.releases("o1"), s.PendingCount())
	}
	if f.releaseCallCount() != 3 {
		t.Fatalf("release must be attempted exactly 3 times (2 failures + success), got %d", f.releaseCallCount())
	}
	order, _ := s.GetOrder("o1")
	if order.Status != ordersvc.StatusCancelled {
		t.Fatalf("cancelled, got %q", order.Status)
	}
	assertNoBadCalls(t, f)
}

func TestVerifyHandleEventUnknownOrderFails(t *testing.T) {
	f := newFake()
	s := ordersvc.New(f)
	err := s.HandleEvent(ordersvc.Event{ID: "ghost:1", OrderID: "ghost", SKU: "SKU-1", Qty: 1, Type: ordersvc.EventOrderCreated, Seq: 1})
	if err == nil {
		t.Fatal("event for unknown order should fail")
	}
	if f.reserveCalls != 0 {
		t.Fatalf("no downstream call for unknown order, got %d", f.reserveCalls)
	}
	err = s.HandleEvent(ordersvc.Event{ID: "ghost:2", OrderID: "ghost", SKU: "SKU-1", Qty: 1, Type: ordersvc.EventOrderCancelled, Seq: 2})
	if err == nil {
		t.Fatal("cancel event for unknown order should fail")
	}
	if f.reserveCallCount() != 0 || f.releaseCallCount() != 0 {
		t.Fatalf("no downstream call for unknown order events: reserveCalls=%d releaseCalls=%d", f.reserveCallCount(), f.releaseCallCount())
	}
	assertNoBadCalls(t, f)
}

func TestVerifyFailedOrderCannotBeCancelled(t *testing.T) {
	f := newFake()
	f.alwaysFail["bad"] = true
	s := ordersvc.New(f)
	if _, err := createOrder(t, s, f, "bad", "SKU-1", 1); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		s.ProcessPending()
	}
	if _, err := s.CancelOrder("bad"); err == nil {
		t.Fatal("failed order should not be cancellable")
	}
}

func TestVerifyManyOrdersAllConfirmExactlyOnce(t *testing.T) {
	f := newFake()
	s := ordersvc.New(f)
	for i := 0; i < 50; i++ {
		id := fmt.Sprintf("o%02d", i)
		if _, err := createOrder(t, s, f, id, "SKU-1", 1); err != nil {
			t.Fatal(err)
		}
	}
	if n := s.ProcessPending(); n != 50 {
		t.Fatalf("expected 50 processed, got %d", n)
	}
	for i := 0; i < 50; i++ {
		id := fmt.Sprintf("o%02d", i)
		order, _ := s.GetOrder(id)
		if order.Status != ordersvc.StatusConfirmed || f.reserves(id) != 1 {
			t.Fatalf("%s status=%q reserves=%d", id, order.Status, f.reserves(id))
		}
	}
}

func TestVerifyConcurrentCreatesAndProcessing(t *testing.T) {
	f := newFake()
	s := ordersvc.New(f)
	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			id := fmt.Sprintf("o%02d", i)
			f.expect(id, "SKU-1", 1)
			_, _ = s.CreateOrder(id, "SKU-1", 1)
		}(i)
	}
	wg.Wait()
	for s.PendingCount() > 0 {
		s.ProcessPending()
	}
	total := 0
	for i := 0; i < 20; i++ {
		total += f.reserves(fmt.Sprintf("o%02d", i))
	}
	if total != 20 {
		t.Fatalf("expected 20 reservations, got %d", total)
	}
}

func TestVerifyOrderFieldsPreserved(t *testing.T) {
	f := newFake()
	s := ordersvc.New(f)
	created, err := createOrder(t, s, f, "o1", "SKU-9", 7)
	if err != nil {
		t.Fatal(err)
	}
	s.ProcessPending()
	got, ok := s.GetOrder("o1")
	if !ok || got.ID != "o1" || got.SKU != "SKU-9" || got.Qty != 7 {
		t.Fatalf("fields not preserved: created=%+v got=%+v", created, got)
	}
}

// --- Round 2 hardening: duplicate cancel delivery, terminal-state
// duplicate creates, cancel poison, unknown types, true concurrency,
// slow downstream, and processed-count semantics ---

func TestVerifyLateCreateReplayAfterCancelDoesNotResurrect(t *testing.T) {
	f := newFake()
	s := ordersvc.New(f)
	if _, err := createOrder(t, s, f, "o1", "SKU-1", 1); err != nil {
		t.Fatal(err)
	}
	var createEv ordersvc.Event
	for _, e := range s.PendingEvents() {
		if e.OrderID == "o1" && e.Type == ordersvc.EventOrderCreated {
			createEv = e
		}
	}
	if createEv.ID == "" {
		t.Fatalf("create event not pending: %+v", s.PendingEvents())
	}
	s.ProcessPending()
	if _, err := s.CancelOrder("o1"); err != nil {
		t.Fatal(err)
	}
	s.ProcessPending()
	order, _ := s.GetOrder("o1")
	if order.Status != ordersvc.StatusCancelled || f.reserves("o1") != 1 || f.releases("o1") != 1 {
		t.Fatalf("setup: status=%q reserves=%d releases=%d", order.Status, f.reserves("o1"), f.releases("o1"))
	}
	// At-least-once redelivery of the original create event arriving
	// after the cancellation completed must not reserve again
	// (inventory leak) or resurrect the order.
	if err := s.HandleEvent(createEv); err != nil {
		t.Fatal(err)
	}
	order, _ = s.GetOrder("o1")
	if order.Status != ordersvc.StatusCancelled || f.reserves("o1") != 1 || f.releases("o1") != 1 {
		t.Fatalf("late create replay resurrected order: status=%q reserves=%d releases=%d", order.Status, f.reserves("o1"), f.releases("o1"))
	}
	assertNoBadCalls(t, f)
}

func TestVerifyDuplicateCancelDeliveryIsIdempotent(t *testing.T) {
	f := newFake()
	s := ordersvc.New(f)
	if _, err := createOrder(t, s, f, "o1", "SKU-1", 1); err != nil {
		t.Fatal(err)
	}
	s.ProcessPending()
	if _, err := s.CancelOrder("o1"); err != nil {
		t.Fatal(err)
	}
	if f.releaseCallCount() != 0 {
		t.Fatalf("CancelOrder called downstream synchronously: %d release calls", f.releaseCallCount())
	}
	events := s.PendingEvents()
	if len(events) != 1 || events[0].Type != ordersvc.EventOrderCancelled {
		t.Fatalf("expected 1 cancel event, got %+v", events)
	}
	// At-least-once delivery: the same cancel event arrives three times.
	for i := 0; i < 3; i++ {
		if err := s.HandleEvent(events[0]); err != nil {
			t.Fatal(err)
		}
	}
	if f.releases("o1") != 1 {
		t.Fatalf("duplicate cancel delivery released %d times", f.releases("o1"))
	}
	order, _ := s.GetOrder("o1")
	if order.Status != ordersvc.StatusCancelled {
		t.Fatalf("cancelled, got %q", order.Status)
	}
	assertNoBadCalls(t, f)
}

func TestVerifyDuplicateCreateAfterTerminalStates(t *testing.T) {
	// After confirmation: same id + same params returns the confirmed
	// order, adds no event, reserves no second time.
	f := newFake()
	s := ordersvc.New(f)
	if _, err := createOrder(t, s, f, "o1", "SKU-1", 2); err != nil {
		t.Fatal(err)
	}
	s.ProcessPending()
	again, err := createOrder(t, s, f, "o1", "SKU-1", 2)
	if err != nil {
		t.Fatal(err)
	}
	if again.Status != ordersvc.StatusConfirmed || s.PendingCount() != 0 || f.reserves("o1") != 1 {
		t.Fatalf("duplicate after confirm: status=%q pending=%d reserves=%d", again.Status, s.PendingCount(), f.reserves("o1"))
	}
	// Terminal state does not waive parameter conflict detection.
	if _, err := createOrder(t, s, f, "o1", "SKU-2", 2); err == nil {
		t.Fatal("duplicate after confirm with different sku should conflict")
	}
	if _, err := createOrder(t, s, f, "o1", "SKU-1", 5); err == nil {
		t.Fatal("duplicate after confirm with different qty should conflict")
	}
	if s.PendingCount() != 0 || f.reserves("o1") != 1 {
		t.Fatalf("conflicting duplicate must not add event/reservation: pending=%d reserves=%d", s.PendingCount(), f.reserves("o1"))
	}
	assertNoBadCalls(t, f)
	// After cancellation: returns the cancelled order, no resurrection.
	if _, err := s.CancelOrder("o1"); err != nil {
		t.Fatal(err)
	}
	s.ProcessPending()
	again, err = createOrder(t, s, f, "o1", "SKU-1", 2)
	if err != nil {
		t.Fatal(err)
	}
	if again.Status != ordersvc.StatusCancelled || s.PendingCount() != 0 || f.reserves("o1") != 1 || f.releases("o1") != 1 {
		t.Fatalf("duplicate after cancel: status=%q pending=%d reserves=%d releases=%d", again.Status, s.PendingCount(), f.reserves("o1"), f.releases("o1"))
	}
	if _, err := createOrder(t, s, f, "o1", "SKU-2", 2); err == nil {
		t.Fatal("duplicate after cancel with different sku should conflict")
	}
	if _, err := createOrder(t, s, f, "o1", "SKU-1", 5); err == nil {
		t.Fatal("duplicate after cancel with different qty should conflict")
	}
	if s.PendingCount() != 0 || f.reserves("o1") != 1 || f.releases("o1") != 1 {
		t.Fatalf("conflicting duplicate after cancel changed state: pending=%d reserves=%d releases=%d", s.PendingCount(), f.reserves("o1"), f.releases("o1"))
	}
	assertNoBadCalls(t, f)
	// After failure: returns the failed order, no new event or dead letter.
	f2 := newFake()
	f2.alwaysFail["bad"] = true
	s2 := ordersvc.New(f2)
	if _, err := createOrder(t, s2, f2, "bad", "SKU-1", 1); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		s2.ProcessPending()
	}
	again, err = createOrder(t, s2, f2, "bad", "SKU-1", 1)
	if err != nil {
		t.Fatal(err)
	}
	if again.Status != ordersvc.StatusFailed || s2.PendingCount() != 0 || len(s2.DeadLetters()) != 1 {
		t.Fatalf("duplicate after failure: status=%q pending=%d dead=%d", again.Status, s2.PendingCount(), len(s2.DeadLetters()))
	}
	if _, err := createOrder(t, s2, f2, "bad", "SKU-2", 1); err == nil {
		t.Fatal("duplicate after failure with different sku should conflict")
	}
	if _, err := createOrder(t, s2, f2, "bad", "SKU-1", 9); err == nil {
		t.Fatal("duplicate after failure with different qty should conflict")
	}
	if s2.PendingCount() != 0 || len(s2.DeadLetters()) != 1 {
		t.Fatalf("conflicting duplicate after failure changed state: pending=%d dead=%d", s2.PendingCount(), len(s2.DeadLetters()))
	}
	assertNoBadCalls(t, f2)
}

func TestVerifyCancelPoisonDeadLetters(t *testing.T) {
	f := newFake()
	s := ordersvc.New(f)
	if _, err := createOrder(t, s, f, "o1", "SKU-1", 1); err != nil {
		t.Fatal(err)
	}
	s.ProcessPending()
	f.mu.Lock()
	f.failRelease["o1"] = 10
	f.mu.Unlock()
	if _, err := s.CancelOrder("o1"); err != nil {
		t.Fatal(err)
	}
	if f.releaseCallCount() != 0 {
		t.Fatalf("CancelOrder called downstream synchronously: %d release calls", f.releaseCallCount())
	}
	for i := 0; i < 3; i++ {
		if n := s.ProcessPending(); n != 0 {
			t.Fatalf("failed/dead-lettered cancel must not count as processed: n=%d", n)
		}
	}
	// Exactly 3 release attempts in total, and no more after dead-letter.
	if f.releaseCallCount() != 3 {
		t.Fatalf("cancel poison must be attempted exactly 3 times, got %d release calls", f.releaseCallCount())
	}
	s.ProcessPending()
	if f.releaseCallCount() != 3 {
		t.Fatalf("dead-lettered cancel must not be retried, release calls=%d", f.releaseCallCount())
	}
	assertNoBadCalls(t, f)
	// The release never succeeded, so the order must not report a clean
	// cancellation: the cancel event dead-letters and the order is failed
	// (needs manual intervention), with the reservation still held.
	dead := s.DeadLetters()
	if len(dead) != 1 || dead[0].OrderID != "o1" || dead[0].Type != ordersvc.EventOrderCancelled {
		t.Fatalf("expected cancel dead letter, got %+v", dead)
	}
	order, _ := s.GetOrder("o1")
	if order.Status != ordersvc.StatusFailed {
		t.Fatalf("cancel poison order should be failed, got %q", order.Status)
	}
	if f.reserves("o1") != 1 || f.releases("o1") != 0 || s.PendingCount() != 0 {
		t.Fatalf("reserves=%d releases=%d pending=%d", f.reserves("o1"), f.releases("o1"), s.PendingCount())
	}
	// Other orders are unaffected.
	if _, err := createOrder(t, s, f, "good", "SKU-1", 1); err != nil {
		t.Fatal(err)
	}
	s.ProcessPending()
	good, _ := s.GetOrder("good")
	if good.Status != ordersvc.StatusConfirmed || f.reserves("good") != 1 {
		t.Fatalf("good order after cancel poison: status=%q reserves=%d", good.Status, f.reserves("good"))
	}
	assertNoBadCalls(t, f)
}

func TestVerifyUnknownEventTypeFails(t *testing.T) {
	f := newFake()
	s := ordersvc.New(f)
	if _, err := createOrder(t, s, f, "o1", "SKU-1", 1); err != nil {
		t.Fatal(err)
	}
	err := s.HandleEvent(ordersvc.Event{ID: "o1:99", OrderID: "o1", SKU: "SKU-1", Qty: 1, Type: "order_shipped", Seq: 1})
	if err == nil {
		t.Fatal("unknown event type should fail")
	}
	if f.reserves("o1") != 0 {
		t.Fatalf("unknown type must not reach downstream, reserves=%d", f.reserves("o1"))
	}
	// The unknown event consumed nothing: the real create still applies.
	s.ProcessPending()
	order, _ := s.GetOrder("o1")
	if order.Status != ordersvc.StatusConfirmed || f.reserves("o1") != 1 {
		t.Fatalf("create after unknown type: status=%q reserves=%d", order.Status, f.reserves("o1"))
	}
	assertNoBadCalls(t, f)
}

func TestVerifyProcessPendingCountsOnlyNewlyApplied(t *testing.T) {
	f := newFake()
	s := ordersvc.New(f)
	if _, err := createOrder(t, s, f, "o1", "SKU-1", 1); err != nil {
		t.Fatal(err)
	}
	events := s.PendingEvents()
	if len(events) != 1 {
		t.Fatalf("expected 1 event, got %d", len(events))
	}
	if err := s.HandleEvent(events[0]); err != nil {
		t.Fatal(err)
	}
	// Already applied via HandleEvent: ProcessPending cleans the outbox
	// entry but must not count it as newly processed.
	if n := s.ProcessPending(); n != 0 {
		t.Fatalf("already-applied event counted again: n=%d", n)
	}
	if s.PendingCount() != 0 || f.reserves("o1") != 1 {
		t.Fatalf("pending=%d reserves=%d", s.PendingCount(), f.reserves("o1"))
	}
}

func TestVerifyConcurrentMixedOperations(t *testing.T) {
	f := newFake()
	s := ordersvc.New(f)
	for i := 0; i < 20; i++ {
		id := fmt.Sprintf("o%02d", i)
		if _, err := createOrder(t, s, f, id, "SKU-1", 1); err != nil {
			t.Fatal(err)
		}
	}
	events := s.PendingEvents()
	var wg sync.WaitGroup
	// Consumers driving the outbox concurrently.
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 20; i++ {
				s.ProcessPending()
			}
		}()
	}
	// Duplicate at-least-once deliveries racing the consumers.
	for _, e := range events {
		wg.Add(1)
		go func(e ordersvc.Event) {
			defer wg.Done()
			_ = s.HandleEvent(e)
			_ = s.HandleEvent(e)
		}(e)
	}
	// Cancellations racing consumption.
	for i := 0; i < 20; i += 2 {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			_, _ = s.CancelOrder(fmt.Sprintf("o%02d", i))
		}(i)
	}
	// Concurrent readers racing writers: read paths must be locked too
	// (caught by -race and by map concurrent-access crashes otherwise).
	stopReaders := make(chan struct{})
	var readers sync.WaitGroup
	for g := 0; g < 4; g++ {
		readers.Add(1)
		go func() {
			defer readers.Done()
			for {
				select {
				case <-stopReaders:
					return
				default:
				}
				for i := 0; i < 30; i++ {
					_, _ = s.GetOrder(fmt.Sprintf("o%02d", i))
				}
				_ = s.PendingEvents()
				_ = s.PendingCount()
				_ = s.DeadLetters()
			}
		}()
	}
	// New creates racing everything else.
	for i := 20; i < 30; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			id := fmt.Sprintf("o%02d", i)
			f.expect(id, "SKU-1", 1)
			_, _ = s.CreateOrder(id, "SKU-1", 1)
		}(i)
	}
	wg.Wait()
	close(stopReaders)
	readers.Wait()
	for i := 0; i < 10 && s.PendingCount() > 0; i++ {
		s.ProcessPending()
	}
	if s.PendingCount() != 0 {
		t.Fatalf("pending=%d after drain", s.PendingCount())
	}
	if len(s.DeadLetters()) != 0 {
		t.Fatalf("unexpected dead letters: %+v", s.DeadLetters())
	}
	for i := 0; i < 30; i++ {
		id := fmt.Sprintf("o%02d", i)
		order, ok := s.GetOrder(id)
		if !ok {
			t.Fatalf("%s missing", id)
		}
		if f.reserves(id) > 1 || f.releases(id) > 1 {
			t.Fatalf("%s reserves=%d releases=%d, want at most once each", id, f.reserves(id), f.releases(id))
		}
		if i < 20 && i%2 == 0 {
			if order.Status != ordersvc.StatusCancelled || f.reserves(id) != f.releases(id) {
				t.Fatalf("%s cancelled but reserves=%d releases=%d status=%q", id, f.reserves(id), f.releases(id), order.Status)
			}
		} else {
			if order.Status != ordersvc.StatusConfirmed || f.reserves(id) != 1 || f.releases(id) != 0 {
				t.Fatalf("%s status=%q reserves=%d releases=%d", id, order.Status, f.reserves(id), f.releases(id))
			}
		}
	}
	assertNoBadCalls(t, f)
}

// blockingDownstream blocks Reserve for one order until released, to prove
// a slow downstream cannot block the request path.
type blockingDownstream struct {
	inner          *fakeDownstream
	blockID        string
	entered        chan struct{}
	release        chan struct{}
	once           sync.Once
	blockReleaseID string
	enteredRelease chan struct{}
	releaseRelease chan struct{}
	onceRelease    sync.Once
}

func (b *blockingDownstream) Reserve(orderID, sku string, qty int) error {
	if orderID == b.blockID {
		b.once.Do(func() { close(b.entered) })
		<-b.release
	}
	return b.inner.Reserve(orderID, sku, qty)
}

func (b *blockingDownstream) Release(orderID string) error {
	if orderID == b.blockReleaseID {
		b.onceRelease.Do(func() { close(b.enteredRelease) })
		<-b.releaseRelease
	}
	return b.inner.Release(orderID)
}

func TestVerifySlowDownstreamDoesNotBlockCreate(t *testing.T) {
	f := newFake()
	b := &blockingDownstream{inner: f, blockID: "slow", entered: make(chan struct{}), release: make(chan struct{})}
	s := ordersvc.New(b)
	f.expect("slow", "SKU-1", 1)
	f.expect("other", "SKU-1", 1)
	f.expect("victim", "SKU-1", 1)
	if _, err := s.CreateOrder("victim", "SKU-1", 1); err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		_, _ = s.CreateOrder("slow", "SKU-1", 1)
		s.ProcessPending()
	}()
	select {
	case <-b.entered:
	case <-time.After(5 * time.Second):
		close(b.release)
		<-done
		t.Fatal("downstream Reserve was never entered")
	}
	// While Reserve for "slow" is blocked inside the consumer, creating
	// another order (and reading state) must not block.
	created := make(chan error, 1)
	go func() {
		if _, ok := s.GetOrder("slow"); !ok {
			created <- errors.New("slow order missing during blocked reserve")
			return
		}
		_ = s.PendingEvents()
		_ = s.PendingCount()
		_ = s.DeadLetters()
		if _, err := s.CreateOrder("other", "SKU-1", 1); err != nil {
			created <- err
			return
		}
		// Cancelling another order must not block behind the slow
		// Reserve either (task.md: slow downstream does not block
		// create/cancel/read).
		_, err := s.CancelOrder("victim")
		created <- err
	}()
	select {
	case err := <-created:
		if err != nil {
			close(b.release)
			<-done
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		close(b.release)
		<-done
		t.Fatal("CreateOrder blocked behind slow downstream")
	}
	close(b.release)
	<-done
	s.ProcessPending()
	slow, _ := s.GetOrder("slow")
	other, _ := s.GetOrder("other")
	if slow.Status != ordersvc.StatusConfirmed || other.Status != ordersvc.StatusConfirmed {
		t.Fatalf("slow=%q other=%q", slow.Status, other.Status)
	}
	if f.reserves("slow") != 1 || f.reserves("other") != 1 {
		t.Fatalf("reserves slow=%d other=%d", f.reserves("slow"), f.reserves("other"))
	}
	victim, _ := s.GetOrder("victim")
	if victim.Status != ordersvc.StatusCancelled || f.reserves("victim") > 1 || f.reserves("victim") != f.releases("victim") {
		t.Fatalf("victim cancelled during slow reserve: status=%q reserves=%d releases=%d", victim.Status, f.reserves("victim"), f.releases("victim"))
	}
	assertNoBadCalls(t, f)

	// Slow Release must not block the request path either: while the
	// consumer is blocked inside Release for "slow", CreateOrder and
	// GetOrder must still complete.
	b.blockReleaseID = "slow"
	b.enteredRelease = make(chan struct{})
	b.releaseRelease = make(chan struct{})
	f.expect("third", "SKU-1", 1)
	releaseCallsBefore := f.releaseCallCount() // victim's release, already applied
	// CancelOrder itself must return without calling Release: run it in
	// a goroutine so a synchronous-release implementation fails fast
	// instead of hanging the whole suite on the blocked downstream.
	cancelDone := make(chan error, 1)
	go func() {
		_, err := s.CancelOrder("slow")
		cancelDone <- err
	}()
	select {
	case err := <-cancelDone:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		close(b.releaseRelease)
		<-cancelDone
		t.Fatal("CancelOrder blocked on downstream Release (synchronous cancel)")
	}
	if f.releaseCallCount() != releaseCallsBefore {
		t.Fatalf("CancelOrder called downstream synchronously: release calls %d -> %d", releaseCallsBefore, f.releaseCallCount())
	}
	done2 := make(chan struct{})
	go func() {
		defer close(done2)
		s.ProcessPending()
	}()
	select {
	case <-b.enteredRelease:
	case <-time.After(5 * time.Second):
		close(b.releaseRelease)
		<-done2
		t.Fatal("downstream Release was never entered")
	}
	created2 := make(chan error, 1)
	go func() {
		if _, ok := s.GetOrder("slow"); !ok {
			created2 <- errors.New("slow order missing during blocked release")
			return
		}
		if _, ok := s.GetOrder("other"); !ok {
			created2 <- errors.New("other order missing during blocked release")
			return
		}
		_ = s.PendingEvents()
		_ = s.PendingCount()
		_ = s.DeadLetters()
		_, err := s.CreateOrder("third", "SKU-1", 1)
		created2 <- err
	}()
	select {
	case err := <-created2:
		if err != nil {
			close(b.releaseRelease)
			<-done2
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		close(b.releaseRelease)
		<-done2
		t.Fatal("CreateOrder/GetOrder blocked behind slow Release")
	}
	close(b.releaseRelease)
	<-done2
	s.ProcessPending()
	slow, _ = s.GetOrder("slow")
	third, _ := s.GetOrder("third")
	if slow.Status != ordersvc.StatusCancelled || third.Status != ordersvc.StatusConfirmed {
		t.Fatalf("slow=%q third=%q", slow.Status, third.Status)
	}
	if f.releases("slow") != 1 || f.reserves("third") != 1 {
		t.Fatalf("releases slow=%d reserves third=%d", f.releases("slow"), f.reserves("third"))
	}
	assertNoBadCalls(t, f)
}

// gatedDownstream blocks every Reserve until the gate is opened and
// reports each entry, so a test can deterministically observe whether a
// second concurrent application reaches the downstream while the first
// is still in flight.
type gatedDownstream struct {
	inner   *fakeDownstream
	entered chan string
	release chan struct{}
}

func (g *gatedDownstream) Reserve(orderID, sku string, qty int) error {
	g.entered <- orderID
	<-g.release
	return g.inner.Reserve(orderID, sku, qty)
}

func (g *gatedDownstream) Release(orderID string) error {
	return g.inner.Release(orderID)
}

// A duplicate delivery (or a second consumer round) racing an in-flight
// application of the same event must not reserve twice. Unlocking around
// the downstream call without an in-flight/per-order claim is the classic
// double-reserve bug of this refactor; the gate makes it deterministic
// instead of relying on scheduling luck or the race detector.
func TestVerifyInFlightDuplicateDoesNotDoubleReserve(t *testing.T) {
	f := newFake()
	g := &gatedDownstream{inner: f, entered: make(chan string, 10), release: make(chan struct{})}
	s := ordersvc.New(g)
	f.expect("o1", "SKU-1", 1)
	createDone := make(chan error, 1)
	go func() {
		_, err := s.CreateOrder("o1", "SKU-1", 1)
		createDone <- err
	}()
	select {
	case <-g.entered:
		close(g.release)
		<-createDone
		t.Fatal("CreateOrder called downstream synchronously")
	case err := <-createDone:
		if err != nil {
			close(g.release)
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		close(g.release)
		<-createDone
		t.Fatal("CreateOrder did not return")
	}
	events := s.PendingEvents()
	if len(events) != 1 {
		close(g.release)
		t.Fatalf("expected 1 pending create event, got %+v", events)
	}
	createEv := events[0]
	firstDone := make(chan struct{})
	go func() {
		defer close(firstDone)
		s.ProcessPending()
	}()
	select {
	case id := <-g.entered:
		if id != "o1" {
			close(g.release)
			<-firstDone
			t.Fatalf("unexpected downstream entry for %q", id)
		}
	case <-time.After(5 * time.Second):
		close(g.release)
		<-firstDone
		t.Fatal("consumer never entered downstream Reserve")
	}
	// While the first application is blocked inside Reserve, deliver the
	// same event again and start a second consumer round. A correct
	// implementation claims the order in flight (or serializes per
	// order), so neither reaches the downstream; a missing claim lets
	// the duplicate enter Reserve here, deterministically.
	handleDone := make(chan error, 1)
	go func() { handleDone <- s.HandleEvent(createEv) }()
	secondDone := make(chan struct{})
	go func() {
		defer close(secondDone)
		s.ProcessPending()
	}()
	secondEntered := false
	select {
	case <-g.entered:
		secondEntered = true
	case <-time.After(500 * time.Millisecond):
	}
	close(g.release)
	for _, done := range []chan struct{}{firstDone, secondDone} {
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Fatal("consumer round did not finish after gate opened")
		}
	}
	select {
	case <-handleDone:
	case <-time.After(5 * time.Second):
		t.Fatal("duplicate HandleEvent did not finish after gate opened")
	}
	s.ProcessPending()
	if secondEntered || f.reserves("o1") != 1 || f.reserveCallCount() != 1 {
		t.Fatalf("in-flight duplicate reserved twice: secondEntered=%v reserves=%d reserveCalls=%d", secondEntered, f.reserves("o1"), f.reserveCallCount())
	}
	order, _ := s.GetOrder("o1")
	if order.Status != ordersvc.StatusConfirmed || s.PendingCount() != 0 {
		t.Fatalf("status=%q pending=%d", order.Status, s.PendingCount())
	}
	assertNoBadCalls(t, f)
}

// A cancel event buffered out of order and then drained when the create
// lands must still be attempted exactly 3 times in total before
// dead-lettering: the drain attempt and the outbox round must not both
// count (and call) the same round twice, making 4 downstream attempts.
func TestVerifyBufferedCancelReleaseAttemptsExactlyThree(t *testing.T) {
	f := newFake()
	s := ordersvc.New(f)
	if _, err := createOrder(t, s, f, "o1", "SKU-1", 1); err != nil {
		t.Fatal(err)
	}
	if f.reserveCallCount() != 0 {
		t.Fatalf("CreateOrder called downstream synchronously: %d reserve calls", f.reserveCallCount())
	}
	if _, err := s.CancelOrder("o1"); err != nil {
		t.Fatal(err)
	}
	if f.releaseCallCount() != 0 {
		t.Fatalf("CancelOrder called downstream synchronously: %d release calls", f.releaseCallCount())
	}
	events := s.PendingEvents()
	if len(events) != 2 {
		// Outbox compaction removed the unsent create: downstream net
		// effect must be zero and the order cancelled.
		s.ProcessPending()
		order, _ := s.GetOrder("o1")
		if order.Status != ordersvc.StatusCancelled || f.reserves("o1") != f.releases("o1") || f.reserves("o1") > 1 {
			t.Fatalf("compaction: status=%q reserves=%d releases=%d", order.Status, f.reserves("o1"), f.releases("o1"))
		}
		assertNoBadCalls(t, f)
		return
	}
	f.mu.Lock()
	f.failRelease["o1"] = 10
	f.mu.Unlock()
	// Deliver the cancel (seq 2) before the create (seq 1) is applied:
	// buffering consumers hold it, NACK consumers reject it for later
	// redelivery via the outbox. Either way the release attempts that
	// follow must total exactly 3.
	_ = s.HandleEvent(events[1])
	assertNoBadCalls(t, f)
	for i := 0; i < 3; i++ {
		s.ProcessPending()
	}
	s.ProcessPending()
	order, _ := s.GetOrder("o1")
	if f.reserves("o1") == 0 {
		// Tombstone: cancel recorded first, create never reserved, so
		// there is nothing to release and no poison path.
		if f.releases("o1") != 0 || f.releaseCallCount() != 0 || order.Status != ordersvc.StatusCancelled {
			t.Fatalf("tombstone: status=%q reserves=%d releases=%d releaseCalls=%d", order.Status, f.reserves("o1"), f.releases("o1"), f.releaseCallCount())
		}
		assertNoBadCalls(t, f)
		return
	}
	if f.releaseCallCount() != 3 {
		t.Fatalf("buffered cancel must be attempted exactly 3 times in total, got %d release calls", f.releaseCallCount())
	}
	dead := s.DeadLetters()
	if len(dead) != 1 || dead[0].OrderID != "o1" || dead[0].Type != ordersvc.EventOrderCancelled {
		t.Fatalf("expected cancel dead letter, got %+v", dead)
	}
	if order.Status != ordersvc.StatusFailed || s.PendingCount() != 0 {
		t.Fatalf("status=%q pending=%d", order.Status, s.PendingCount())
	}
	assertNoBadCalls(t, f)
}
