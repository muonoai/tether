package cluster

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

const (
	// logSubjects holds the QoS 1 and 2 log. See the subject package.
	logSubjects = "d.>"
	// ctlSubjects holds control messages between nodes.
	ctlSubjects = "ctl.>"
	// logDuplicateWindow is how long the log stream remembers Nats-Msg-Id.
	logDuplicateWindow = 2 * time.Minute
	// controlMaxAge is how long a control message stays in its stream.
	controlMaxAge = time.Hour
	// limitMarkerTTL is how long the sessions, retained and load buckets keep the
	// marker an expired key leaves behind. Per-key TTL needs it, and watchers
	// see the expiry through it.
	limitMarkerTTL = time.Minute
	// streamMaxConsumers is the consumer limit of every stream and bucket of
	// the cell. A node holds one consumer on the log and one on the retained
	// bucket for each tenant with clients on it, and the log carries the
	// replays and the shared groups besides, so 10k tenants on 3 nodes come to
	// 30k on each before those. nats-server 2.15 caps a stream that sets no
	// limit at 1000 (default_max_consumers), and it reads an unlimited one
	// (-1) as not set, so only a positive number gets past that. This one is
	// far above what a cell reaches: at the limit every new tenant is refused,
	// whoever used the consumers up, so it is no use as a quota.
	streamMaxConsumers = 1_000_000
)

// Provision creates the cell's streams and buckets, or updates them to the
// settings below when they exist. Call it as often as you like, from every
// node.
//
//   - TETHER_LOG_<CELL>: subjects "d.>", file storage, MaxAge
//     maxSessionExpiry (0 keeps messages until a limit removes them), a 2
//     minute duplicate window.
//   - TETHER_CTL_<CELL>: subjects "ctl.>", file storage, MaxAge 1 hour.
//   - tether-sessions-<cell>: history 1, limit markers, LimitMarkerTTL 1 minute.
//   - tether-retained-<cell>: limit markers, LimitMarkerTTL 1 minute.
//   - tether-members-<cell>: history 1.
//   - tether-load-<cell>: history 1, limit markers, LimitMarkerTTL 1 minute.
//   - tether-cursors-<cell>: history 1, MaxAge maxSessionExpiry (the log's
//     DefaultLogMaxAge when that is 0): a checkpoint older than the log's
//     messages has nothing left to say.
//
// Every one gets a consumer limit of streamMaxConsumers, also one an earlier
// release made without a limit: JetStream takes the change on an existing
// stream, consumers and all. A NATS account that allows fewer consumers per
// stream refuses that, and then the stream is left without a limit of its own,
// so the account's applies, and Provision logs it at Warn.
//
// Every one gets c.Replicas() replicas, except that with automatic replicas
// (Config.Replicas 0) one that exists with more keeps them: a node that
// counted fewer servers (a seed-only route list, a server that advertises
// nothing) never scales the cell's streams down. With automatic replicas
// Provision reads each one first, retrying the way it retries a create, and
// fails rather than guess when it cannot. The subjects are not namespaced by
// cell, so two cells cannot share a NATS account.
func Provision(ctx context.Context, c *Conn, cfg Config, maxSessionExpiry time.Duration) error {
	if c == nil {
		return errors.New("cluster: provision: nil connection")
	}

	if err := checkCell(cfg.Cell); err != nil {
		return err
	}

	if maxSessionExpiry < 0 {
		return fmt.Errorf("cluster: provision: negative session expiry %s", maxSessionExpiry)
	}

	replicas := c.replicas

	streams := []jetstream.StreamConfig{
		{
			Name:         cfg.LogStream(),
			Description:  "tether QoS 1 and 2 message log",
			Subjects:     []string{logSubjects},
			Storage:      jetstream.FileStorage,
			Retention:    jetstream.LimitsPolicy,
			Replicas:     replicas,
			MaxAge:       maxSessionExpiry,
			Duplicates:   logDuplicateWindow,
			MaxConsumers: streamMaxConsumers,
		},
		{
			Name:         cfg.ControlStream(),
			Description:  "tether control messages between nodes",
			Subjects:     []string{ctlSubjects},
			Storage:      jetstream.FileStorage,
			Retention:    jetstream.LimitsPolicy,
			Replicas:     replicas,
			MaxAge:       controlMaxAge,
			MaxConsumers: streamMaxConsumers,
		},
	}

	for i := range streams {
		n, err := keepReplicas(ctx, c, cfg, streams[i].Name, replicas)
		if err != nil {
			return fmt.Errorf("cluster: provision stream %s: %w", streams[i].Name, err)
		}

		streams[i].Replicas = n
	}

	for _, sc := range streams {
		if err := provisionStream(ctx, c, sc); err != nil {
			return fmt.Errorf("cluster: provision stream %s: %w", sc.Name, err)
		}
	}

	if err := checkLimitMarkers(ctx, c); err != nil {
		return fmt.Errorf("cluster: provision buckets: %w", err)
	}

	buckets := []jetstream.KeyValueConfig{
		{
			Bucket:         cfg.SessionsBucket(),
			Description:    "tether session ownership and state",
			History:        1,
			Storage:        jetstream.FileStorage,
			Replicas:       replicas,
			LimitMarkerTTL: limitMarkerTTL,
		},
		{
			Bucket:         cfg.RetainedBucket(),
			Description:    "tether retained messages",
			History:        1,
			Storage:        jetstream.FileStorage,
			Replicas:       replicas,
			LimitMarkerTTL: limitMarkerTTL,
		},
		{
			Bucket:      cfg.MembersBucket(),
			Description: "tether live nodes",
			History:     1,
			Storage:     jetstream.FileStorage,
			Replicas:    replicas,
		},
		{
			Bucket:         cfg.LoadBucket(),
			Description:    "tether per-node load reports",
			History:        1,
			Storage:        jetstream.FileStorage,
			Replicas:       replicas,
			LimitMarkerTTL: limitMarkerTTL,
		},
		{
			Bucket:      cfg.CursorsBucket(),
			Description: "tether cursor checkpoints",
			History:     1,
			Storage:     jetstream.FileStorage,
			Replicas:    replicas,
			TTL:         cursorsMaxAge(maxSessionExpiry),
		},
	}

	for i := range buckets {
		n, err := keepReplicas(ctx, c, cfg, kvStreamPrefix+buckets[i].Bucket, replicas)
		if err != nil {
			return fmt.Errorf("cluster: provision bucket %s: %w", buckets[i].Bucket, err)
		}

		buckets[i].Replicas = n
	}

	for _, bc := range buckets {
		if err := provisionStream(ctx, c, bucketStream(bc)); err != nil {
			return fmt.Errorf("cluster: provision bucket %s: %w", bc.Bucket, err)
		}
	}

	return nil
}

// provisionStream creates the stream sc describes, or updates it. An account
// whose own consumer limit is under sc's refuses the config as over the limit;
// the stream then goes without one, which leaves the account's in charge.
func provisionStream(ctx context.Context, c *Conn, sc jetstream.StreamConfig) error {
	apply := func(ctx context.Context) error {
		_, err := c.js.CreateOrUpdateStream(ctx, sc)

		return err
	}

	err := retryUnanswered(ctx, apply)
	if !isConsumerLimit(err) {
		return err
	}

	c.logger.Warn("cluster: the NATS account limits the consumers of a stream; the cell needs one per tenant and node on it, "+
		"and refuses new tenants at the limit: raise the account's max_consumers if that is too low",
		"stream", sc.Name, "wanted", sc.MaxConsumers)

	sc.MaxConsumers = -1

	return retryUnanswered(ctx, apply)
}

// checkLimitMarkers fails when the server is too old for limit markers
// (before 2.11), which it would otherwise ignore without a word.
func checkLimitMarkers(ctx context.Context, c *Conn) error {
	var info *jetstream.AccountInfo

	err := retryUnanswered(ctx, func(ctx context.Context) error {
		var err error

		info, err = c.js.AccountInfo(ctx)

		return err
	})
	if err != nil {
		return err
	}

	if info.API.Level < 1 {
		return jetstream.ErrLimitMarkerTTLNotSupported
	}

	return nil
}

// bucketStream is the stream behind the bucket bc describes: what nats.go's
// CreateOrUpdateKeyValue would make of it, plus the consumer limit, which a
// KeyValueConfig cannot carry. Setting the limit in a second update instead
// would drop it to the server's default for a moment every time a node of a
// running cell starts. Only the fields Provision uses are translated
// (TestBucketStreamMatchesKeyValue compares the two).
func bucketStream(bc jetstream.KeyValueConfig) jetstream.StreamConfig {
	return jetstream.StreamConfig{
		Name:                   kvStreamPrefix + bc.Bucket,
		Description:            bc.Description,
		Subjects:               []string{"$KV." + bc.Bucket + ".>"},
		Storage:                bc.Storage,
		Replicas:               bc.Replicas,
		MaxMsgsPerSubject:      int64(bc.History),
		MaxAge:                 bc.TTL,
		MaxMsgs:                -1,
		MaxBytes:               -1,
		MaxMsgSize:             -1,
		MaxConsumers:           streamMaxConsumers,
		Duplicates:             2 * time.Minute, // the server's own default
		Discard:                jetstream.DiscardNew,
		AllowRollup:            true,
		DenyDelete:             true,
		AllowDirect:            true,
		AllowMsgTTL:            bc.LimitMarkerTTL > 0,
		SubjectDeleteMarkerTTL: bc.LimitMarkerTTL,
	}
}

// cursorsMaxAge is how long the cursors bucket keeps a checkpoint nobody
// writes again: as long as the log keeps a message.
func cursorsMaxAge(logMaxAge time.Duration) time.Duration {
	if logMaxAge > 0 {
		return logMaxAge
	}

	return DefaultLogMaxAge
}

// kvStreamPrefix names the stream behind a KV bucket.
const kvStreamPrefix = "KV_"

// keepReplicas is the replica count Provision gives the stream named name:
// want, or with automatic replicas the stream's own count when it exists
// with more. The read is retried like a create (retryUnanswered): a stream
// whose leader is being elected leaves it unanswered, and taking that for
// "absent" scaled the cell's streams down to a late node's count. Only a
// stream that does not exist gets want without a read; one that cannot be
// read is an error.
func keepReplicas(ctx context.Context, c *Conn, cfg Config, name string, want int) (int, error) {
	if cfg.Replicas > 0 {
		return want, nil
	}

	have := 0

	err := retryUnanswered(ctx, func(ctx context.Context) error {
		st, err := c.js.Stream(ctx, name)
		if errors.Is(err, jetstream.ErrStreamNotFound) {
			have = 0

			return nil
		}

		if err != nil {
			return err
		}

		have = st.CachedInfo().Config.Replicas

		return nil
	})
	if err != nil {
		return 0, fmt.Errorf("read the replica count: %w", err)
	}

	if have > want {
		c.logger.Info("cluster: keeping the replica count a stream already has", "stream", name, "replicas", have, "counted", want)

		return have, nil
	}

	return want, nil
}
