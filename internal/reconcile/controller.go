package reconcile

import (
	"context"
	"errors"
	"fmt"

	"servicefederator/internal/store"
)

type Controller struct{ store *store.Store }

func New(database *store.Store) *Controller { return &Controller{store: database} }

type Result struct {
	Applied   int              `json:"applied"`
	Blocked   int              `json:"blocked"`
	Decisions []store.Decision `json:"decisions"`
	Receipts  []store.Receipt  `json:"receipts"`
	Errors    []string         `json:"errors,omitempty"`
}

// Run projects the contiguous pending records of every source. PendingInbox
// already withholds records that sit beyond a gap, so each source is walked in
// order. A record that cannot be applied stops only its own source; other
// sources and their watermarks continue to advance independently.
func (c *Controller) Run(ctx context.Context, limit int) (Result, error) {
	pending, err := c.store.PendingInbox(ctx, limit)
	if err != nil {
		return Result{}, err
	}
	var result Result
	failed := make(map[string]struct{})
	for _, envelope := range pending {
		if _, blocked := failed[envelope.PeerID]; blocked {
			// Earlier record of this source is unresolved; ordering forbids
			// projecting anything that follows it.
			continue
		}
		decision, receipt, err := c.store.ApplyInbox(ctx, envelope.PeerID, envelope.Sequence)
		if err != nil {
			failed[envelope.PeerID] = struct{}{}
			result.Blocked++
			if !errors.Is(err, store.ErrNotFound) {
				result.Errors = append(result.Errors, fmt.Sprintf("%s sequence %d: %v", envelope.PeerID, envelope.Sequence, err))
			}
			continue
		}
		result.Applied++
		result.Decisions = append(result.Decisions, decision)
		if receipt != nil {
			result.Receipts = append(result.Receipts, *receipt)
		}
	}
	return result, nil
}
