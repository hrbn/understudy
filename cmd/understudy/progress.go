package main

import (
	"context"
	"fmt"
	"sync"

	"github.com/hrbn/understudy/internal/catalog"
	"github.com/hrbn/understudy/internal/model"
	"github.com/hrbn/understudy/internal/wal"
)

// errShadowCatalogNotLoaded means the progress source can't pick its query
// yet, because the shadow's version isn't known. It counts as no progress:
// the shadow catalog's own failed loads already reach the breaker.
var errShadowCatalogNotLoaded = fmt.Errorf("%w: the shadow catalog hasn't loaded", wal.ErrNoProgress)

// lazySubscriptionProgress builds the subscription progress source once the
// shadow catalog has loaded, because its query depends on the shadow's
// major version, and the shadow may be down at startup.
type lazySubscriptionProgress struct {
	querier      wal.ValueQuerier
	subscription string
	snapshots    func() *catalog.Snapshot

	mutex  sync.Mutex
	source *wal.SubscriptionSource
}

func (p *lazySubscriptionProgress) Applied(ctx context.Context) (model.LSN, error) {
	p.mutex.Lock()
	if p.source == nil {
		snapshot := p.snapshots()
		if snapshot == nil {
			p.mutex.Unlock()
			return 0, errShadowCatalogNotLoaded
		}
		source, err := wal.NewSubscriptionSource(p.querier, p.subscription, snapshot.ServerVersionNum)
		if err != nil {
			p.mutex.Unlock()
			return 0, err
		}
		p.source = source
	}
	source := p.source
	p.mutex.Unlock()
	return source.Applied(ctx)
}
