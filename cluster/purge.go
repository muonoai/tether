package cluster

import (
	"context"
	"fmt"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/muonoai/tether"
	"github.com/muonoai/tether/subject"
)

// PurgeTenant deletes every message of tenant from the cell's log, "$"
// topics included: the release of a tenant that moved to another cell, so
// nothing it left here is ever read again (a session or a shared group of
// the tenant created here later starts past it). Other tenants' messages are
// untouched. A context without a deadline gets 10 s; an unreachable
// JetStream wraps ErrUnavailable.
func (l *Log) PurgeTenant(ctx context.Context, tenant string) error {
	filter := subject.LogTenantAll(tenant)
	if filter == "" {
		return fmt.Errorf("cluster: purge tenant: empty tenant: %w", tether.ErrInvalidInput)
	}

	ctx, cancel := opContext(ctx)
	defer cancel()

	st, err := l.stream(ctx)
	if err != nil {
		return err
	}

	if err := st.Purge(ctx, jetstream.WithPurgeSubject(filter)); err != nil {
		return l.wrapErr("purge tenant", err)
	}

	return nil
}
