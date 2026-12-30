// Copyright (c) 2026 Tulir Asokan
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package whatsmeow

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	waBinary "go.mau.fi/whatsmeow/binary"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
)

var callPeer = types.JID{User: "300", Server: types.HiddenUserServer}

func callNode(id string, child waBinary.Node) waBinary.Node {
	if child.Attrs == nil {
		child.Attrs = waBinary.Attrs{}
	}
	child.Attrs["call-id"], child.Attrs["call-creator"] = "CALL", callPeer
	return waBinary.Node{
		Tag:     "call",
		Attrs:   waBinary.Attrs{"id": id, "from": callPeer, "t": "1700000000"},
		Content: []waBinary.Node{child},
	}
}

func ackNode(id, class string) waBinary.Node {
	return waBinary.Node{Tag: "ack", Attrs: waBinary.Attrs{"id": id, "class": class, "from": callPeer, "type": "offer"}}
}

// lastNode is a node every client confirms. Its ack proves that whatever was sent before it was handled.
func lastNode() waBinary.Node {
	return waBinary.Node{Tag: "receipt", Attrs: waBinary.Attrs{"id": "LAST", "from": callPeer, "t": "1700000000"}}
}

// drain collects what the client sent until it confirms lastNode.
func (w *wire) drain() (nodes []*waBinary.Node) {
	w.t.Helper()
	w.Send(lastNode())
	for {
		node := w.Next()
		if node.Attrs["id"] == "LAST" {
			return nodes
		}
		nodes = append(nodes, node)
	}
}

func newCallClient(t *testing.T) (*Client, *wire, chan any) {
	t.Helper()
	cli := NewClient(newDevice(), nil)
	cli.SynchronousAck = true
	dispatched := make(chan any, 1024)
	cli.AddEventHandler(func(evt any) { dispatched <- evt })
	return cli, connectWire(t, cli), dispatched
}

func TestRawCallHandler_SeesCallAndCallAck(t *testing.T) {
	cli, server, _ := newCallClient(t)
	var seen []string
	cli.SetRawCallHandler(func(_ context.Context, node *waBinary.Node) RawCallResult {
		seen = append(seen, fmt.Sprintf("%s %s", node.Tag, node.Attrs["id"]))
		return RawCallDefault
	})
	server.Send(callNode("1", waBinary.Node{Tag: "offer"}))
	server.Send(ackNode("2", "message"))
	server.Send(ackNode("3", "call"))
	server.Send(callNode("4", waBinary.Node{Tag: "terminate"}))
	server.drain()
	if got, want := fmt.Sprint(seen), "[call 1 ack 3 call 4]"; got != want {
		t.Fatalf("handler saw %s, want %s", got, want)
	}
}

func TestRawCallHandler_Result(t *testing.T) {
	for _, test := range []struct {
		name         string
		result       RawCallResult
		wantsAck     bool
		wantsOffered bool
	}{
		{"default", RawCallDefault, true, true},
		{"confirmed", RawCallConfirmed, false, true},
		{"handled", RawCallHandled, false, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			cli, server, dispatched := newCallClient(t)
			cli.SetRawCallHandler(func(context.Context, *waBinary.Node) RawCallResult { return test.result })
			server.Send(callNode("1", waBinary.Node{Tag: "offer"}))
			if isAcked := len(server.drain()) == 1; isAcked != test.wantsAck {
				t.Errorf("acked = %t, want %t", isAcked, test.wantsAck)
			}
			_, isOffer := (<-dispatched).(*events.CallOffer)
			if isOffer != test.wantsOffered {
				t.Errorf("dispatched the offer = %t, want %t", isOffer, test.wantsOffered)
			}
		})
	}
}

func TestRawCallHandler_PanicFallsBack(t *testing.T) {
	cli, server, dispatched := newCallClient(t)
	cli.SetRawCallHandler(func(context.Context, *waBinary.Node) RawCallResult { panic("boom") })
	server.Send(ackNode("1", "call"))
	server.Send(callNode("2", waBinary.Node{Tag: "offer"}))
	if sent := server.drain(); len(sent) != 1 || sent[0].Attrs["id"] != "2" {
		t.Errorf("client sent %v, want one ack for the offer", sent)
	}
	if evt, isOffer := (<-dispatched).(*events.CallOffer); !isOffer {
		t.Errorf("dispatched %T, want the offer", evt)
	}
}

func TestRawCallHandler_NilTurnsItOff(t *testing.T) {
	cli, server, _ := newCallClient(t)
	var calls atomic.Int32
	cli.SetRawCallHandler(func(context.Context, *waBinary.Node) RawCallResult {
		calls.Add(1)
		return RawCallHandled
	})
	cli.SetRawCallHandler(nil)
	server.Send(ackNode("1", "call"))
	server.Send(callNode("2", waBinary.Node{Tag: "offer"}))
	if sent := server.drain(); len(sent) != 1 {
		t.Errorf("client sent %d nodes, want the usual ack", len(sent))
	}
	if calls.Load() != 0 {
		t.Errorf("removed handler ran %d times", calls.Load())
	}
}

// A handler can be removed while a call ack is waiting in the queue.
func TestRawCallHandler_AckQueuedBeforeRemoval(t *testing.T) {
	cli := NewClient(newDevice(), nil)
	node := ackNode("1", "call")
	cli.nodeHandlers["ack"](context.Background(), &node)
}

func TestRawCallHandler_SwapWhileReceiving(t *testing.T) {
	cli, server, _ := newCallClient(t)
	handler := func(context.Context, *waBinary.Node) RawCallResult { return RawCallConfirmed }
	stop, stopped := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(stopped)
		for {
			select {
			case <-stop:
				return
			default:
				cli.SetRawCallHandler(handler)
				cli.SetRawCallHandler(nil)
			}
		}
	}()
	for i := range 500 {
		server.Send(callNode(fmt.Sprint(i), waBinary.Node{Tag: "transport"}))
		server.Send(ackNode(fmt.Sprint(i), "call"))
	}
	server.drain()
	close(stop)
	<-stopped
}

func TestHandleReceipt_CallReceiptIsNotAMessageReceipt(t *testing.T) {
	for _, test := range []struct {
		child            string
		isMessageReceipt bool
	}{
		{"offer", false}, {"accept", false}, {"reject", false}, {"enc_rekey", false}, {"list", true},
	} {
		t.Run(test.child, func(t *testing.T) {
			_, server, dispatched := newCallClient(t)
			server.Send(waBinary.Node{
				Tag:     "receipt",
				Attrs:   waBinary.Attrs{"id": "1", "from": callPeer, "t": "1700000000"},
				Content: []waBinary.Node{{Tag: test.child, Attrs: waBinary.Attrs{"call-id": "CALL", "call-creator": callPeer}}},
			})
			sent := server.drain()
			if len(sent) != 1 || sent[0].Tag != "ack" || sent[0].Attrs["class"] != "receipt" || sent[0].Attrs["id"] != "1" {
				t.Fatalf("client sent %v, want one ack for the receipt", sent)
			}
			var receipt *events.Receipt
			select {
			case evt := <-dispatched:
				receipt = evt.(*events.Receipt)
			case <-time.After(wireTimeout):
				t.Fatal("no receipt was dispatched")
			}
			if isDispatched := receipt.MessageIDs[0] == "1"; isDispatched != test.isMessageReceipt {
				t.Errorf("dispatched as a message receipt = %t, want %t", isDispatched, test.isMessageReceipt)
			}
		})
	}
}
