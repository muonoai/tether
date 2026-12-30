// SPDX-License-Identifier: MIT
// SPDX-FileCopyrightText: 2023 mochi-mqtt, mochi-co
// SPDX-FileContributor: mochi-co

package mqtt

import (
	"slices"
	"sort"
	"sync"
	"sync/atomic"

	"github.com/mochi-mqtt/server/v2/packets"
)

// Inflight is a map of InflightMessage keyed on packet id.
type Inflight struct {
	sync.RWMutex
	internal            map[uint16]packets.Packet // internal contains the inflight packets
	queue               []uint16                  // ids of the packets waiting for send quota (Expiry < 0), oldest first
	held                bool                      // a cloned session's queue waits until its inflights are resent
	receiveQuota        int32                     // remaining inbound qos quota for flow control
	sendQuota           int32                     // remaining outbound qos quota for flow control
	maximumReceiveQuota int32                     // maximum allowed receive quota
	maximumSendQuota    int32                     // maximum allowed send quota
}

// NewInflights returns a new instance of an Inflight packets map.
func NewInflights() *Inflight {
	return &Inflight{
		internal: map[uint16]packets.Packet{},
	}
}

// Set adds or updates an inflight packet by packet id.
func (i *Inflight) Set(m packets.Packet) bool {
	i.Lock()
	defer i.Unlock()

	old, ok := i.internal[m.PacketID]
	i.internal[m.PacketID] = m

	was, is := ok && old.Expiry < 0, m.Expiry < 0
	switch {
	case is && !was:
		i.queue = append(i.queue, m.PacketID)
	case was && !is:
		i.unqueue(m.PacketID)
	}

	return !ok
}

// unqueue takes id out of the queue. The lock is held.
func (i *Inflight) unqueue(id uint16) {
	if n := slices.Index(i.queue, id); n >= 0 {
		i.queue = slices.Delete(i.queue, n, n+1)
	}
}

// Get returns an inflight packet by packet id.
func (i *Inflight) Get(id uint16) (packets.Packet, bool) {
	i.RLock()
	defer i.RUnlock()

	if m, ok := i.internal[id]; ok {
		return m, true
	}

	return packets.Packet{}, false
}

// Len returns the size of the inflight messages map.
func (i *Inflight) Len() int {
	i.RLock()
	defer i.RUnlock()
	return len(i.internal)
}

// Clone returns a new instance of Inflight with the same message data.
// This is used when transferring inflights from a taken-over session. Nothing of its
// queue is sent before release, which ResendInflightMessages calls.
func (i *Inflight) Clone() *Inflight {
	c := NewInflights()
	i.RLock()
	defer i.RUnlock()
	for k, v := range i.internal {
		c.internal[k] = v
	}
	c.queue = slices.Clone(i.queue)
	c.held = true
	return c
}

// GetAll returns all the inflight messages.
func (i *Inflight) GetAll(immediate bool) []packets.Packet {
	i.RLock()
	defer i.RUnlock()

	return i.getAll(immediate)
}

// getAll is GetAll with the lock held.
func (i *Inflight) getAll(immediate bool) []packets.Packet {
	m := []packets.Packet{}
	for _, v := range i.internal {
		if !immediate || (immediate && v.Expiry < 0) {
			m = append(m, v)
		}
	}

	// Created is in seconds, so the packet id, which grows, orders the packets of
	// one second.
	sort.Slice(m, func(i, j int) bool {
		if m[i].Created != m[j].Created {
			return m[i].Created < m[j].Created
		}
		return m[i].PacketID < m[j].PacketID
	})

	return m
}

// NextImmediate returns the next inflight packet which is indicated to be sent immediately.
// This typically occurs when the quota has been exhausted, and we need to wait until new quota
// is free to continue sending.
func (i *Inflight) NextImmediate() (packets.Packet, bool) {
	i.RLock()
	defer i.RUnlock()

	// The lock is taken once: a second RLock under the first deadlocks as soon as a
	// writer waits between the two.
	if len(i.queue) > 0 {
		return i.internal[i.queue[0]], true
	}

	return packets.Packet{}, false
}

// hold decides what happens to a packet just added with Set: it takes one send quota
// for it, or, when none is left or older packets are waiting for it, queues the packet
// and returns true. A client without a receive maximum has no quota to wait for.
func (i *Inflight) hold(id uint16) bool {
	i.Lock()
	defer i.Unlock()

	m, ok := i.internal[id]
	if !ok || i.maximumSendQuota <= 0 || (i.sendQuota > 0 && len(i.queue) == 0) {
		i.addSendQuota(-1)
		return false
	}

	if m.Expiry >= 0 {
		m.Expiry = -1
		i.internal[id] = m
		i.queue = append(i.queue, id)
	}

	return true
}

// takeQueued returns the oldest queued packet, for the caller to send, if there is
// send quota for it. The packet stays in flight until it is acknowledged, as any other:
// its acknowledgement is what returns the quota taken here.
func (i *Inflight) takeQueued() (packets.Packet, bool) {
	i.Lock()
	defer i.Unlock()

	if i.held || len(i.queue) == 0 || (i.maximumSendQuota > 0 && i.sendQuota <= 0) {
		return packets.Packet{}, false
	}

	m := i.internal[i.queue[0]]
	i.queue = i.queue[1:]
	m.Expiry = 0
	i.internal[m.PacketID] = m
	i.addSendQuota(-1)

	return m, true
}

// waiting reports whether packets are queued for send quota.
func (i *Inflight) waiting() bool {
	i.RLock()
	defer i.RUnlock()

	return len(i.queue) > 0
}

// resume sorts out the inflights of a session a connection has inherited: send are to be
// sent now, oldest first, and queued stay in the queue. The connection's quota is what
// send leaves of its receive maximum, and a packet sent before that no longer fits in it
// is queued, as a duplicate. The queue stays held until release.
func (i *Inflight) resume() (send, queued []packets.Packet) {
	i.Lock()
	defer i.Unlock()

	i.held = true
	i.queue = nil
	left := i.maximumSendQuota

	for _, m := range i.getAll(false) {
		if m.FixedHeader.Type == packets.Publish && i.maximumSendQuota > 0 && (left <= 0 || len(i.queue) > 0) {
			if m.Expiry >= 0 {
				m.FixedHeader.Dup = true // [MQTT-3.3.1-1] [MQTT-3.3.1-3]
				m.Expiry = -1
				i.internal[m.PacketID] = m
			}
			i.queue = append(i.queue, m.PacketID)
			queued = append(queued, m)
			continue
		}

		if holdsSendQuota(m) && left > 0 {
			left--
		}

		if m.Expiry < 0 {
			m.Expiry = 0
			i.internal[m.PacketID] = m
			send = append(send, m)
			continue
		}

		if m.FixedHeader.Type == packets.Publish {
			m.FixedHeader.Dup = true // [MQTT-3.3.1-1] [MQTT-3.3.1-3]
		}
		send = append(send, m)
	}

	atomic.StoreInt32(&i.sendQuota, left)

	return send, queued
}

// release lets the queue of a resumed session go.
func (i *Inflight) release() {
	i.Lock()
	defer i.Unlock()
	i.held = false
}

// holdsSendQuota reports whether m, an inflight packet, holds one send quota: it is
// a delivery to the client, and not a queued one. The others answer the client's own
// QoS 2 publishes.
func holdsSendQuota(m packets.Packet) bool {
	switch m.FixedHeader.Type {
	case packets.Puback, packets.Pubrec, packets.Pubcomp:
		return false
	default:
		return m.Expiry >= 0
	}
}

// Delete removes an in-flight message from the map. Returns true if the message existed.
func (i *Inflight) Delete(id uint16) bool {
	i.Lock()
	defer i.Unlock()

	_, ok := i.remove(id)

	return ok
}

// Drop removes an in-flight message that will not be acknowledged, and returns the send
// quota it holds, if any: a queued one holds none. Returns true if the message existed.
func (i *Inflight) Drop(id uint16) bool {
	i.Lock()
	defer i.Unlock()

	m, ok := i.remove(id)
	if ok && holdsSendQuota(m) {
		i.addSendQuota(1)
	}

	return ok
}

// remove takes id out of the map and the queue. The lock is held.
func (i *Inflight) remove(id uint16) (packets.Packet, bool) {
	m, ok := i.internal[id]
	delete(i.internal, id)

	if ok && m.Expiry < 0 {
		i.unqueue(id)
	}

	return m, ok
}

// addSendQuota adds n to the send quota, within 0 and the maximum. The lock is held.
func (i *Inflight) addSendQuota(n int32) {
	q := atomic.LoadInt32(&i.sendQuota) + n
	if q < 0 || (n > 0 && q > atomic.LoadInt32(&i.maximumSendQuota)) {
		return
	}
	atomic.StoreInt32(&i.sendQuota, q)
}

// TakeRecieveQuota reduces the receive quota by 1.
func (i *Inflight) DecreaseReceiveQuota() {
	if atomic.LoadInt32(&i.receiveQuota) > 0 {
		atomic.AddInt32(&i.receiveQuota, -1)
	}
}

// TakeRecieveQuota increases the receive quota by 1.
func (i *Inflight) IncreaseReceiveQuota() {
	if atomic.LoadInt32(&i.receiveQuota) < atomic.LoadInt32(&i.maximumReceiveQuota) {
		atomic.AddInt32(&i.receiveQuota, 1)
	}
}

// ResetReceiveQuota resets the receive quota to the maximum allowed value.
func (i *Inflight) ResetReceiveQuota(n int32) {
	atomic.StoreInt32(&i.receiveQuota, n)
	atomic.StoreInt32(&i.maximumReceiveQuota, n)
}

// DecreaseSendQuota reduces the send quota by 1.
func (i *Inflight) DecreaseSendQuota() {
	i.Lock()
	defer i.Unlock()
	i.addSendQuota(-1)
}

// IncreaseSendQuota increases the send quota by 1.
func (i *Inflight) IncreaseSendQuota() {
	i.Lock()
	defer i.Unlock()
	i.addSendQuota(1)
}

// ResetSendQuota resets the send quota to the maximum allowed value.
func (i *Inflight) ResetSendQuota(n int32) {
	i.Lock()
	defer i.Unlock()
	atomic.StoreInt32(&i.sendQuota, n)
	atomic.StoreInt32(&i.maximumSendQuota, n)
}
