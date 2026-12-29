package ordersvc

import (
	"errors"
	"fmt"
	"sync"
)

const (
	StatusPending   = "pending"
	StatusConfirmed = "confirmed"
	StatusCancelled = "cancelled"
	StatusFailed    = "failed"
)

const (
	EventOrderCreated   = "order_created"
	EventOrderCancelled = "order_cancelled"
)

const maxAttempts = 3

type Order struct {
	ID     string
	SKU    string
	Qty    int
	Status string
}

type Event struct {
	ID      string
	OrderID string
	SKU     string
	Qty     int
	Type    string
	Seq     int
}

// Downstream is the inventory service the order service depends on.
// Reserve must be called with the order's own SKU and quantity; Release
// is only called for an order whose reservation succeeded.
type Downstream interface {
	Reserve(orderID, sku string, qty int) error
	Release(orderID string) error
}

type pendingEvent struct {
	event    Event
	attempts int
}

// Service is the refactored order service: writes go to an outbox and a
// consumer applies them to the downstream asynchronously and idempotently.
//
// Concurrency: mu guards in-memory state only and is never held across a
// downstream call, so a slow downstream cannot block CreateOrder. At most
// one goroutine applies events for a given order at a time (applying);
// concurrent duplicate deliveries observe the in-flight claim and return
// without applying twice. processMu serializes ProcessPending rounds
// against each other, never against the request path.
type Service struct {
	mu         sync.Mutex
	processMu  sync.Mutex
	downstream Downstream
	orders     map[string]*Order
	orderSeq   map[string]int
	outbox     []pendingEvent
	processed  map[string]bool
	nextSeq    map[string]int
	buffered   map[string][]Event
	reserved   map[string]bool
	applying   map[string]string // orderID -> eventID currently applying
	dead       []Event
}

func New(d Downstream) *Service {
	return &Service{
		downstream: d,
		orders:     make(map[string]*Order),
		orderSeq:   make(map[string]int),
		processed:  make(map[string]bool),
		nextSeq:    make(map[string]int),
		buffered:   make(map[string][]Event),
		reserved:   make(map[string]bool),
		applying:   make(map[string]string),
	}
}

func validate(id, sku string, qty int) error {
	if id == "" {
		return errors.New("order id is required")
	}
	if sku == "" {
		return errors.New("sku is required")
	}
	if qty <= 0 {
		return errors.New("qty must be positive")
	}
	return nil
}

func (s *Service) appendEventLocked(order *Order, eventType string) Event {
	s.orderSeq[order.ID]++
	seq := s.orderSeq[order.ID]
	e := Event{
		ID:      fmt.Sprintf("%s:%d", order.ID, seq),
		OrderID: order.ID,
		SKU:     order.SKU,
		Qty:     order.Qty,
		Type:    eventType,
		Seq:     seq,
	}
	s.outbox = append(s.outbox, pendingEvent{event: e})
	return e
}

// CreateOrder records the order and its outbox event atomically and returns
// immediately; the downstream is not called on the request path. Repeating
// the same id with the same parameters returns the existing order in
// whatever state it has reached (pending, confirmed, cancelled or failed)
// and never adds another event.
func (s *Service) CreateOrder(id, sku string, qty int) (Order, error) {
	if err := validate(id, sku, qty); err != nil {
		return Order{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if existing, ok := s.orders[id]; ok {
		if existing.SKU != sku || existing.Qty != qty {
			return Order{}, fmt.Errorf("order %s already exists with different parameters", id)
		}
		return *existing, nil
	}
	order := &Order{ID: id, SKU: sku, Qty: qty, Status: StatusPending}
	s.orders[id] = order
	s.nextSeq[id] = 1
	s.appendEventLocked(order, EventOrderCreated)
	return *order, nil
}

// CancelOrder marks the order cancelled and appends a cancellation event
// to the outbox; the release itself is applied asynchronously. Cancelling
// an already-cancelled order is a no-op. A failed order cannot be
// cancelled.
func (s *Service) CancelOrder(id string) (Order, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	order, ok := s.orders[id]
	if !ok {
		return Order{}, fmt.Errorf("order %s not found", id)
	}
	if order.Status == StatusCancelled {
		return *order, nil
	}
	if order.Status == StatusFailed {
		return Order{}, fmt.Errorf("order %s has failed and cannot be cancelled", id)
	}
	order.Status = StatusCancelled
	s.appendEventLocked(order, EventOrderCancelled)
	return *order, nil
}

func (s *Service) GetOrder(id string) (Order, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	order, ok := s.orders[id]
	if !ok {
		return Order{}, false
	}
	return *order, true
}

func (s *Service) PendingEvents() []Event {
	s.mu.Lock()
	defer s.mu.Unlock()
	events := make([]Event, 0, len(s.outbox))
	for _, p := range s.outbox {
		events = append(events, p.event)
	}
	return events
}

func (s *Service) PendingCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.outbox)
}

func (s *Service) DeadLetters() []Event {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]Event, len(s.dead))
	copy(out, s.dead)
	return out
}

// outcome describes what one handle call did with an event.
type outcome int

const (
	outcomeApplied  outcome = iota // this call applied the event
	outcomeAlready                 // already processed or superseded
	outcomeBuffered                // out of order; buffered for later
	outcomeInFlight                // another goroutine is applying it
	outcomeFailed                  // downstream call failed; retry later
)

// HandleEvent is the consumer entry point. Delivery is at-least-once, so it
// is idempotent by event ID and applies per-order events in sequence
// order. An event that arrives ahead of its predecessor is buffered and
// HandleEvent returns nil; it applies once the predecessor lands.
// Unknown orders and unknown event types are errors and consume nothing.
func (s *Service) HandleEvent(e Event) error {
	_, _, _, err := s.handle(e)
	return err
}

// handle applies one event, then drains any buffered successors that have
// become applicable. It returns the IDs of every event this call applied
// (including drained successors) and, when a drained successor's
// downstream call failed, that successor's ID: the attempt already
// happened in this call, so a caller driving the outbox must count it
// once and not attempt the same event again in the same round (which
// would make a poison event reach the downstream 4 times instead of 3).
// An error is returned only when this event's own downstream call
// failed; a successor that fails while draining stays buffered and is
// retried via the outbox or redelivery.
func (s *Service) handle(e Event) ([]string, string, outcome, error) {
	oc, err := s.applyOne(e)
	if oc != outcomeApplied {
		return nil, "", oc, err
	}
	ids := []string{e.ID}
	// Drain buffered successors in sequence order. Each successor is
	// removed from the buffer only after it applies successfully; on
	// failure it and everything behind it stay buffered, nothing is
	// dropped.
	for {
		next, ok := s.nextBuffered(e.OrderID)
		if !ok {
			return ids, "", outcomeApplied, nil
		}
		oc, err := s.applyOne(next)
		if oc != outcomeApplied {
			_ = err // successor stays buffered; retried via outbox/redelivery
			failedSuccessor := ""
			if oc == outcomeFailed {
				failedSuccessor = next.ID
			}
			return ids, failedSuccessor, outcomeApplied, nil
		}
		s.removeBuffered(next)
		ids = append(ids, next.ID)
	}
}

func (s *Service) nextBuffered(orderID string) (Event, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, b := range s.buffered[orderID] {
		if b.Seq == s.nextSeq[orderID] && !s.processed[b.ID] {
			return b, true
		}
	}
	return Event{}, false
}

func (s *Service) removeBuffered(e Event) {
	s.mu.Lock()
	defer s.mu.Unlock()
	kept := s.buffered[e.OrderID][:0]
	for _, b := range s.buffered[e.OrderID] {
		if b.ID != e.ID {
			kept = append(kept, b)
		}
	}
	s.buffered[e.OrderID] = kept
}

// applyOne claims and applies a single event. The downstream call is made
// without holding mu, so a slow downstream never blocks the request path.
func (s *Service) applyOne(e Event) (outcome, error) {
	s.mu.Lock()
	if e.Type != EventOrderCreated && e.Type != EventOrderCancelled {
		s.mu.Unlock()
		return outcomeFailed, fmt.Errorf("unknown event type %q", e.Type)
	}
	order, ok := s.orders[e.OrderID]
	if !ok {
		s.mu.Unlock()
		return outcomeFailed, fmt.Errorf("order %s not found", e.OrderID)
	}
	if s.processed[e.ID] || e.Seq < s.nextSeq[e.OrderID] {
		s.mu.Unlock()
		return outcomeAlready, nil
	}
	if e.Seq > s.nextSeq[e.OrderID] {
		already := false
		for _, b := range s.buffered[e.OrderID] {
			if b.ID == e.ID {
				already = true
			}
		}
		if !already {
			s.buffered[e.OrderID] = append(s.buffered[e.OrderID], e)
		}
		s.mu.Unlock()
		return outcomeBuffered, nil
	}
	if _, busy := s.applying[e.OrderID]; busy {
		s.mu.Unlock()
		return outcomeInFlight, nil
	}
	s.applying[e.OrderID] = e.ID
	snapshot := *order
	wasReserved := s.reserved[e.OrderID]
	s.mu.Unlock()

	// Decide the downstream call from the snapshot, then make it unlocked.
	var callErr error
	reservedNow := wasReserved
	switch e.Type {
	case EventOrderCreated:
		if wasReserved {
			// Already reserved (e.g. reserve-then-release variant of an
			// earlier delivery); nothing to do.
		} else if snapshot.Status == StatusCancelled || snapshot.Status == StatusFailed {
			// Cancelled before the reservation was applied: skip the
			// reservation; the following cancel event is then a no-op.
		} else {
			callErr = s.downstream.Reserve(snapshot.ID, snapshot.SKU, snapshot.Qty)
			if callErr == nil {
				reservedNow = true
			}
		}
	case EventOrderCancelled:
		if wasReserved {
			callErr = s.downstream.Release(snapshot.ID)
			if callErr == nil {
				reservedNow = false
			}
		}
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.applying, e.OrderID)
	if callErr != nil {
		return outcomeFailed, callErr
	}
	s.reserved[e.OrderID] = reservedNow
	s.processed[e.ID] = true
	s.nextSeq[e.OrderID] = e.Seq + 1
	if current, ok := s.orders[e.OrderID]; ok {
		if e.Type == EventOrderCreated && current.Status == StatusPending {
			current.Status = StatusConfirmed
		}
		if e.Type == EventOrderCancelled && current.Status != StatusFailed {
			// The cancellation has actually been applied (e.g. consumed
			// via HandleEvent without a prior CancelOrder call), so the
			// order must report cancelled, not stay confirmed.
			current.Status = StatusCancelled
		}
	}
	return outcomeApplied, nil
}

// ProcessPending drives the consumer over the current outbox snapshot, in
// order. Each pending event is attempted at most once per call; a failed
// event stays pending for a later call without blocking other orders, and
// after maxAttempts failures it moves to the dead-letter list and its
// order is marked failed (for a cancellation event this signals that the
// reservation could not be released and needs manual intervention, rather
// than reporting a clean cancellation). Events appended while a round is
// running are left for the next round. The return value counts only
// events whose application completed during this call; events already
// applied earlier (e.g. via HandleEvent) are dropped from the outbox
// without being counted again.
func (s *Service) ProcessPending() int {
	s.processMu.Lock()
	defer s.processMu.Unlock()

	s.mu.Lock()
	snapshot := make([]pendingEvent, len(s.outbox))
	copy(snapshot, s.outbox)
	s.mu.Unlock()

	appliedIDs := make(map[string]bool)
	failedIDs := make(map[string]bool)
	// Events already attempted (and failed) as drained successors in
	// this round: count the attempt, but do not call downstream again
	// when their own outbox entry comes up in the same snapshot.
	attemptedFailed := make(map[string]bool)
	for _, p := range snapshot {
		if attemptedFailed[p.event.ID] {
			failedIDs[p.event.ID] = true
			continue
		}
		ids, failedSuccessor, oc, _ := s.handle(p.event)
		if failedSuccessor != "" {
			attemptedFailed[failedSuccessor] = true
			failedIDs[failedSuccessor] = true
		}
		switch oc {
		case outcomeApplied:
			for _, id := range ids {
				appliedIDs[id] = true
			}
		case outcomeFailed:
			failedIDs[p.event.ID] = true
		}
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	remaining := make([]pendingEvent, 0, len(s.outbox))
	for _, p := range s.outbox {
		switch {
		case s.processed[p.event.ID]:
			// Applied (this round or earlier): leaves the outbox.
			continue
		case failedIDs[p.event.ID]:
			p.attempts++
			if p.attempts >= maxAttempts {
				s.deadLetterLocked(p.event)
				continue
			}
			remaining = append(remaining, p)
		default:
			// Buffered, in flight elsewhere, or appended during this
			// round: stays pending, no attempt counted.
			remaining = append(remaining, p)
		}
	}
	s.outbox = remaining
	return len(appliedIDs)
}

// deadLetterLocked records a poison event and marks its order failed.
// Buffered successors of a dead-lettered event can never apply in
// sequence, so they are dead-lettered as well instead of being stranded.
func (s *Service) deadLetterLocked(e Event) {
	s.dead = append(s.dead, e)
	if order, ok := s.orders[e.OrderID]; ok {
		order.Status = StatusFailed
	}
	if buffered := s.buffered[e.OrderID]; len(buffered) > 0 {
		for _, b := range buffered {
			// The dead-lettered event itself may still sit in the
			// buffer (buffered out of order, then drained); do not
			// record it twice.
			if b.ID != e.ID && !s.processed[b.ID] {
				s.dead = append(s.dead, b)
			}
		}
		s.buffered[e.OrderID] = nil
	}
}
