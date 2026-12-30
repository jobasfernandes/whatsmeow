// Copyright (c) 2026 Tulir Asokan
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package whatsmeow

import (
	"context"
	"testing"
	"time"

	waBinary "go.mau.fi/whatsmeow/binary"
)

// deliveryContext calls onDeliver when the response is about to be delivered.
type deliveryContext struct {
	context.Context
	onDeliver func()
}

func (ctx deliveryContext) Done() <-chan struct{} {
	ctx.onDeliver()
	return ctx.Context.Done()
}

// A request can time out in the same instant its response arrives. Closing the channel
// between the lookup and the delivery made the delivery panic.
func TestReceiveResponse_RacesCancel(t *testing.T) {
	cli := NewClient(newDevice(), nil)
	waiter := cli.waitResponse("1")
	cancelled := make(chan struct{})
	ctx := deliveryContext{context.Background(), func() {
		go func() {
			cli.cancelResponse("1", waiter)
			close(cancelled)
		}()
		select {
		case <-cancelled:
		case <-time.After(50 * time.Millisecond):
		}
	}}
	cli.receiveResponse(ctx, &waBinary.Node{Tag: "ack", Attrs: waBinary.Attrs{"id": "1"}})
	<-cancelled
	if response, isDelivered := <-waiter; !isDelivered || response.Attrs["id"] != "1" {
		t.Errorf("response = %v, delivered = %t", response, isDelivered)
	}
}
