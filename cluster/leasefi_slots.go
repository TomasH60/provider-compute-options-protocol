package cluster

import (
	"context"
	"errors"
	"time"

	errorsmod "cosmossdk.io/errors"
	sdk "github.com/cosmos/cosmos-sdk/types"
	"github.com/cosmos/cosmos-sdk/types/query"
	aclient "pkg.akt.dev/go/node/client/v1beta3"
	mtypes "pkg.akt.dev/go/node/market/v1"
	mvbeta "pkg.akt.dev/go/node/market/v1beta5"

	"github.com/akash-network/provider/leasefi"
)

const slotRetry = 5 * time.Second

type leaseSlotWatcher struct {
	ctx       context.Context
	cancel    context.CancelFunc
	svc       *service
	recovered chan mtypes.LeaseID
	expired   chan mtypes.LeaseID
	finished  chan mtypes.LeaseID
	// Only the cluster service loop accesses tracked.
	tracked map[mtypes.LeaseID]trackedLeaseSlot
}

type trackedLeaseSlot struct {
	updates chan time.Time
	cancel  context.CancelFunc
}

func newLeaseSlotWatcher(ctx context.Context, svc *service) *leaseSlotWatcher {
	ctx, cancel := context.WithCancel(ctx)
	watcher := &leaseSlotWatcher{
		ctx: ctx, cancel: cancel, svc: svc,
		recovered: make(chan mtypes.LeaseID),
		expired:   make(chan mtypes.LeaseID),
		finished:  make(chan mtypes.LeaseID),
		tracked:   make(map[mtypes.LeaseID]trackedLeaseSlot),
	}
	go watcher.reconcile()
	return watcher
}

func (w *leaseSlotWatcher) track(id mtypes.LeaseID, end time.Time) {
	if id.Provider != w.svc.session.Provider().GetOwner() {
		return
	}
	if tracked, exists := w.tracked[id]; exists {
		if !end.IsZero() {
			select {
			case tracked.updates <- end:
			default:
			}
		}
		return
	}
	updates := make(chan time.Time, 1)
	ctx, cancel := context.WithCancel(w.ctx)
	w.tracked[id] = trackedLeaseSlot{updates: updates, cancel: cancel}
	go func() {
		defer cancel()
		w.watch(ctx, id, end, updates)
		select {
		case w.finished <- id:
		case <-w.ctx.Done():
		}
	}()
}

func (w *leaseSlotWatcher) stop(id mtypes.LeaseID) {
	if tracked, exists := w.tracked[id]; exists {
		tracked.cancel()
	}
}

func (w *leaseSlotWatcher) untrack(id mtypes.LeaseID) { delete(w.tracked, id) }

func (w *leaseSlotWatcher) reconcile() {
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()
	for {
		for _, state := range []mtypes.Lease_State{mtypes.LeaseActive, mtypes.LeaseReclaiming} {
			if err := w.scan(state); err != nil && w.ctx.Err() == nil {
				w.svc.log.Error("could not reconcile LeaseFi leases", "err", err)
			}
		}
		select {
		case <-w.ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (w *leaseSlotWatcher) scan(state mtypes.Lease_State) error {
	ctx, cancel := context.WithTimeout(w.ctx, 15*time.Second)
	defer cancel()
	request := &mvbeta.QueryLeasesRequest{
		Filters:    mtypes.LeaseFilters{Provider: w.svc.session.Provider().GetOwner(), State: state.String()},
		Pagination: &query.PageRequest{Limit: 100},
	}
	for {
		response, err := w.svc.session.Client().Query().Market().Leases(ctx, request)
		if err != nil {
			return err
		}
		for _, entry := range response.Leases {
			select {
			case w.recovered <- entry.GetLease().ID:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		request.Pagination.Key = response.GetPagination().GetNextKey()
		if len(request.Pagination.Key) == 0 {
			return nil
		}
	}
}

func (w *leaseSlotWatcher) watch(ctx context.Context, id mtypes.LeaseID, end time.Time, updates <-chan time.Time) {
	for end.IsZero() {
		end, _ = leasefi.ReadEnd(id)
		if !end.IsZero() {
			break
		}
		window, err := leasefi.Lookup(ctx, "recover", id.Owner, id.DSeq, id.GSeq, id.Provider, nil)
		if errors.Is(err, leasefi.ErrUnbound) {
			return
		}
		if err == nil {
			end = window.End
			break
		}
		if ctx.Err() != nil {
			return
		}
		w.svc.log.Error("could not recover LeaseFi deadline", "lease", id, "err", err)
		timer := time.NewTimer(slotRetry)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case end = <-updates:
		case <-timer.C:
		}
		timer.Stop()
	}

	if cached, err := leasefi.ReadEnd(id); err != nil || !cached.Equal(end) {
		if err := leasefi.RememberEnd(id, end); err != nil {
			w.svc.log.Error("could not save LeaseFi deadline", "lease", id, "err", err)
		}
	}

	timer := time.NewTimer(time.Until(end))
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return
	case <-timer.C:
	}

	// Stop serving before broadcasting. Teardown must not depend on Akash RPC.
	select {
	case <-ctx.Done():
		return
	case w.expired <- id:
	}
	w.svc.log.Info("LeaseFi slot ended, closing lease", "lease", id, "deadline", end)
	for {
		if w.closeLease(ctx, id) {
			return
		}
		timer.Reset(slotRetry)
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
		}
	}
}

func (w *leaseSlotWatcher) closeLease(parent context.Context, id mtypes.LeaseID) bool {
	ctx, cancel := context.WithTimeout(parent, 20*time.Second)
	defer cancel()
	tx := &mvbeta.MsgCloseBid{ID: id.BidID(), Reason: mtypes.LeaseClosedReasonUnspecified}
	_, err := w.svc.session.Client().Tx().BroadcastMsgs(ctx, []sdk.Msg{tx}, aclient.WithResultCodeAsError())
	if err == nil || parent.Err() != nil {
		return true
	}

	// A tenant or a previous broadcast may already have closed this lease.
	queryCtx, cancelQuery := context.WithTimeout(parent, 5*time.Second)
	defer cancelQuery()
	response, queryErr := w.svc.session.Client().Query().Market().Lease(queryCtx, &mvbeta.QueryLeaseRequest{ID: id})
	if errorsmod.IsOf(queryErr, mtypes.ErrLeaseNotFound) ||
		(queryErr == nil && response.GetLease().State == mtypes.LeaseClosed) {
		return true
	}
	w.svc.log.Error("LeaseFi lease closure will be retried", "lease", id, "err", err)
	return false
}
