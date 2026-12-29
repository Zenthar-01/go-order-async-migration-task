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
type Downstream interface {
	Reserve(orderID, sku string, qty int) error
	Release(orderID string) error
}

// Service is the legacy order service: every request synchronously calls the
// downstream inventory service on the request path. When the downstream is
// slow or down, orders fail with it; a client retry reserves twice.
type Service struct {
	mu         sync.Mutex
	downstream Downstream
	orders     map[string]*Order
}

func New(d Downstream) *Service {
	return &Service{downstream: d, orders: make(map[string]*Order)}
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

func (s *Service) CreateOrder(id, sku string, qty int) (Order, error) {
	if err := validate(id, sku, qty); err != nil {
		return Order{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.downstream.Reserve(id, sku, qty); err != nil {
		return Order{}, err
	}
	order := &Order{ID: id, SKU: sku, Qty: qty, Status: StatusConfirmed}
	s.orders[id] = order
	return *order, nil
}

func (s *Service) CancelOrder(id string) (Order, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	order, ok := s.orders[id]
	if !ok {
		return Order{}, fmt.Errorf("order %s not found", id)
	}
	if err := s.downstream.Release(id); err != nil {
		return Order{}, err
	}
	order.Status = StatusCancelled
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

// The legacy service has no outbox or consumer; these exist so callers and
// the verifier compile against the same API before and after the refactor.
func (s *Service) PendingEvents() []Event { return nil }
func (s *Service) PendingCount() int      { return 0 }
func (s *Service) DeadLetters() []Event   { return nil }
func (s *Service) ProcessPending() int    { return 0 }

// HandleEvent is the legacy webhook handler: it applies every delivery,
// including duplicates, straight to the downstream.
func (s *Service) HandleEvent(e Event) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	switch e.Type {
	case EventOrderCreated:
		return s.downstream.Reserve(e.OrderID, e.SKU, e.Qty)
	case EventOrderCancelled:
		return s.downstream.Release(e.OrderID)
	default:
		return fmt.Errorf("unknown event type %q", e.Type)
	}
}
