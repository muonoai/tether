package cluster

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/muonoai/tether"
)

// Sentinel errors of the cluster package. Wrap them with %w and match with
// errors.Is.
var (
	// ErrLostCAS means a compare-and-set against a KV bucket lost the race.
	// JetStream reports it as error 10071 (wrong last sequence) or 10164
	// (the same, while the winner's write is still in flight on a replicated
	// stream), and both map here. The error also wraps the JetStream error, so
	// errors.As finds the *jetstream.APIError.
	ErrLostCAS = errors.New("tether/cluster: lost compare-and-set")

	// ErrFenced means this node no longer holds the lease it was acting under
	// and must stop acting for the sessions it owned.
	ErrFenced = errors.New("tether/cluster: node is fenced")

	// ErrUnavailable means NATS or JetStream could not be reached in time.
	ErrUnavailable = errors.New("tether/cluster: nats or jetstream unavailable")

	// ErrTooLarge means a write is over the NATS server's max_payload
	// (Conn.MaxPayload), headers included, or over a stream's maximum
	// message size (JetStream error 10054). Sending it again never helps:
	// an error wrapping it also wraps tether.ErrInvalidInput.
	ErrTooLarge = errors.New("tether/cluster: message too large for nats")

	// ErrConsumerLimit means JetStream refused a consumer because its stream
	// has as many as it may (error 10026): the log's for a reader, a replay or
	// a shared group, or the retained bucket's for a load or a watch. Every
	// node needs one of each per tenant, so a cell at the limit takes no new
	// tenants until some leave. The limit is the NATS account's max_consumers,
	// or that of a stream Provision has not updated.
	ErrConsumerLimit = errors.New("tether/cluster: stream is at its consumer limit")
)

// codeMaxConsumers is nats-server's JSMaximumConsumersLimitErr (10026).
// nats.go has no exported constant for it.
const codeMaxConsumers = 10026

// isConsumerLimit reports whether err is JetStream error 10026. KV watches
// make their consumer through nats.go's older API, which has an error type of
// its own.
func isConsumerLimit(err error) bool {
	var api *jetstream.APIError
	if errors.As(err, &api) {
		return api.ErrorCode == codeMaxConsumers
	}

	var old *nats.APIError

	return errors.As(err, &old) && old.ErrorCode == codeMaxConsumers
}

// consumerLimitLogEvery is how often a node logs that a stream is at its
// consumer limit. Clients that are refused come back within seconds, each with
// the same error.
const consumerLimitLogEvery = time.Minute

// consumerLimit wraps err, a consumer of stream refused at the limit, with
// ErrConsumerLimit, and logs it at Error, once per consumerLimitLogEvery.
func (c *Conn) consumerLimit(op, stream string, err error) error {
	now := time.Now().UnixNano()
	if last := c.limitLogged.Load(); (last == 0 || now-last >= int64(consumerLimitLogEvery)) && c.limitLogged.CompareAndSwap(last, now) {
		c.logger.Error("cluster: a stream is at its consumer limit, so this node cannot serve tenants it does not serve yet: "+
			"raise max_consumers of the NATS account, or of the stream if the account has none",
			"stream", stream, "op", op, "error", err)
	}

	return fmt.Errorf("cluster: %s: %w: %w", op, ErrConsumerLimit, err)
}

// codeMessageTooLarge is nats-server's JSStreamMessageExceedsMaximumErr
// (10054). nats.go has no exported constant for it.
const codeMessageTooLarge jetstream.ErrorCode = 10054

// isTooLarge reports whether err says a write was too large: nats.go's
// ErrMaxPayload, checked before anything is sent, or JetStream error 10054.
func isTooLarge(err error) bool {
	if errors.Is(err, nats.ErrMaxPayload) {
		return true
	}

	var api *jetstream.APIError

	return errors.As(err, &api) && api.ErrorCode == codeMessageTooLarge
}

// wrapTooLarge wraps a too large err for op with ErrTooLarge and
// tether.ErrInvalidInput.
func wrapTooLarge(op string, err error) error {
	return fmt.Errorf("cluster: %s: %w: %w: %w", op, ErrTooLarge, tether.ErrInvalidInput, err)
}

// codeWrongLastSeqConstant is nats-server's JSStreamWrongLastSequenceConstantErr
// (10164). nats.go has no exported constant for it.
const codeWrongLastSeqConstant jetstream.ErrorCode = 10164

// isLostCAS reports whether err says a compare-and-set lost: JetStream error
// 10071 or 10164, or one of nats.go's own names for them.
func isLostCAS(err error) bool {
	if err == nil {
		return false
	}

	var api *jetstream.APIError
	if errors.As(err, &api) &&
		(api.ErrorCode == jetstream.JSErrCodeStreamWrongLastSequence || api.ErrorCode == codeWrongLastSeqConstant) {
		return true
	}

	return errors.Is(err, jetstream.ErrKeyExists) || errors.Is(err, jetstream.ErrKeyRevisionMismatch)
}

// isUnavailable reports whether err means NATS could not be reached, or did
// not answer in time.
func isUnavailable(err error) bool {
	return errors.Is(err, nats.ErrTimeout) ||
		errors.Is(err, nats.ErrNoResponders) ||
		errors.Is(err, nats.ErrConnectionClosed) ||
		errors.Is(err, nats.ErrDisconnected) ||
		errors.Is(err, jetstream.ErrNoStreamResponse) ||
		errors.Is(err, jetstream.ErrAsyncPublishTimeout) ||
		errors.Is(err, context.DeadlineExceeded)
}
