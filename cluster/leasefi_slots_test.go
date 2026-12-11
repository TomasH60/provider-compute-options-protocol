package cluster

import (
	"context"
	"errors"
	"testing"
	"time"

	sdk "github.com/cosmos/cosmos-sdk/types"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	clientmocks "pkg.akt.dev/go/mocks/node/client"
	marketmocks "pkg.akt.dev/go/mocks/node/client/market"
	mtypes "pkg.akt.dev/go/node/market/v1"
	mvbeta "pkg.akt.dev/go/node/market/v1beta5"
	"pkg.akt.dev/go/testutil"

	"github.com/akash-network/provider/leasefi"
	"github.com/akash-network/provider/session"
)

func TestLeaseFiRecoversDeadlineAndRetriesClose(t *testing.T) {
	t.Setenv("AKASH_HOME", t.TempDir())
	t.Setenv("AKASH_BID_PRICE_SCRIPT_PATH", "")
	provider := testutil.Provider(t)
	id := testutil.LeaseID(t)
	id.Provider = provider.Owner
	end := time.Now().Truncate(time.Second).Add(2 * time.Second)
	require.NoError(t, leasefi.RememberEnd(id, end))

	client := &clientmocks.Client{}
	tx := &clientmocks.TxClient{}
	queries := &clientmocks.QueryClient{}
	market := &marketmocks.QueryClient{}
	client.On("Tx").Return(tx)
	client.On("Query").Return(queries)
	queries.On("Market").Return(market)
	closeBid := []sdk.Msg{&mvbeta.MsgCloseBid{ID: id.BidID(), Reason: mtypes.LeaseClosedReasonUnspecified}}
	tx.On("BroadcastMsgs", mock.Anything, closeBid, mock.Anything).Return(nil, errors.New("RPC unavailable")).Once()
	market.On("Lease", mock.Anything, &mvbeta.QueryLeaseRequest{ID: id}).
		Return(&mvbeta.QueryLeaseResponse{Lease: mtypes.Lease{ID: id, State: mtypes.LeaseActive}}, nil).Once()
	tx.On("BroadcastMsgs", mock.Anything, closeBid, mock.Anything).Return(&sdk.Result{}, nil).Once()

	log := testutil.Logger(t)
	watcher := &leaseSlotWatcher{
		svc:     &service{session: session.New(log, client, &provider, -1), log: log},
		expired: make(chan mtypes.LeaseID),
	}
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
	defer cancel()
	done := make(chan struct{})
	go func() {
		defer close(done)
		watcher.watch(ctx, id, time.Time{}, nil)
	}()

	select {
	case got := <-watcher.expired:
		require.Equal(t, id, got)
		require.False(t, time.Now().Before(end))
	case <-ctx.Done():
		t.Fatal("no workload teardown was requested")
	}

	select {
	case <-done:
		tx.AssertExpectations(t)
		market.AssertExpectations(t)
	case <-ctx.Done():
		t.Fatal("lease was not closed after retry")
	}
}
