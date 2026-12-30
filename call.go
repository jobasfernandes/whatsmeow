// Copyright (c) 2021 Tulir Asokan
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package whatsmeow

import (
	"context"
	"runtime/debug"

	waBinary "go.mau.fi/whatsmeow/binary"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
)

// RawCallResult says what is left for the client to do with a node a RawCallHandler has seen.
type RawCallResult int

const (
	// RawCallDefault confirms the node and dispatches its event, as if there were no handler.
	RawCallDefault RawCallResult = iota
	// RawCallConfirmed only dispatches the event: the handler has already confirmed the node.
	RawCallConfirmed
	// RawCallHandled does nothing else.
	RawCallHandled
)

// RawCallHandler sees every <call> and <ack class="call"> node before the client does.
// It runs in the queue that also delivers messages, so it must return quickly.
type RawCallHandler func(ctx context.Context, node *waBinary.Node) RawCallResult

// SetRawCallHandler replaces the handler for raw call nodes. A nil handler turns it off.
// It is safe to call at any time, also while connected.
func (cli *Client) SetRawCallHandler(handler RawCallHandler) {
	if handler == nil {
		cli.rawCallHandler.Store(nil)
		return
	}
	cli.rawCallHandler.Store(&handler)
}

func (cli *Client) runRawCallHandler(ctx context.Context, node *waBinary.Node) (result RawCallResult) {
	handler := cli.rawCallHandler.Load()
	if handler == nil {
		return RawCallDefault
	}
	defer func() {
		if err := recover(); err != nil {
			cli.Log.Errorf("Raw call handler panicked while handling a <%s>: %v\n%s", node.Tag, err, debug.Stack())
			result = RawCallDefault
		}
	}()
	return (*handler)(ctx, node)
}

// isWantedAck reports whether an ack nobody waits for belongs to the raw call handler.
// The server answers a call offer with an ack that carries the relays.
func (cli *Client) isWantedAck(node *waBinary.Node) bool {
	return node.Tag == "ack" && node.Attrs["class"] == "call" && cli.rawCallHandler.Load() != nil
}

func (cli *Client) handleCallAck(ctx context.Context, node *waBinary.Node) {
	cli.runRawCallHandler(ctx, node)
}

func (cli *Client) handleCallEvent(ctx context.Context, node *waBinary.Node) {
	switch cli.runRawCallHandler(ctx, node) {
	case RawCallDefault:
		defer cli.maybeDeferredAck(ctx, node)()
	case RawCallHandled:
		return
	}

	if len(node.GetChildren()) != 1 {
		cli.dispatchEvent(&events.UnknownCallEvent{Node: node})
		return
	}
	ag := node.AttrGetter()
	child := node.GetChildren()[0]
	cag := child.AttrGetter()
	basicMeta := types.BasicCallMeta{
		From:        ag.JID("from"),
		Timestamp:   ag.UnixTime("t"),
		CallCreator: cag.JID("call-creator"),
		CallID:      cag.String("call-id"),
		GroupJID:    cag.OptionalJIDOrEmpty("group-jid"),
	}
	if basicMeta.CallCreator.Server == types.HiddenUserServer {
		basicMeta.CallCreatorAlt = cag.OptionalJIDOrEmpty("caller_pn")
	} else {
		// This may not actually exist
		basicMeta.CallCreatorAlt = cag.OptionalJIDOrEmpty("caller_lid")
	}
	switch child.Tag {
	case "offer":
		cli.dispatchEvent(&events.CallOffer{
			BasicCallMeta: basicMeta,
			CallRemoteMeta: types.CallRemoteMeta{
				RemotePlatform: ag.String("platform"),
				RemoteVersion:  ag.String("version"),
			},
			Data: &child,
		})
	case "offer_notice":
		cli.dispatchEvent(&events.CallOfferNotice{
			BasicCallMeta: basicMeta,
			Media:         cag.String("media"),
			Type:          cag.String("type"),
			Data:          &child,
		})
	case "relaylatency":
		cli.dispatchEvent(&events.CallRelayLatency{
			BasicCallMeta: basicMeta,
			Data:          &child,
		})
	case "accept":
		cli.dispatchEvent(&events.CallAccept{
			BasicCallMeta: basicMeta,
			CallRemoteMeta: types.CallRemoteMeta{
				RemotePlatform: ag.String("platform"),
				RemoteVersion:  ag.String("version"),
			},
			Data: &child,
		})
	case "preaccept":
		cli.dispatchEvent(&events.CallPreAccept{
			BasicCallMeta: basicMeta,
			CallRemoteMeta: types.CallRemoteMeta{
				RemotePlatform: ag.String("platform"),
				RemoteVersion:  ag.String("version"),
			},
			Data: &child,
		})
	case "transport":
		cli.dispatchEvent(&events.CallTransport{
			BasicCallMeta: basicMeta,
			CallRemoteMeta: types.CallRemoteMeta{
				RemotePlatform: ag.String("platform"),
				RemoteVersion:  ag.String("version"),
			},
			Data: &child,
		})
	case "terminate":
		cli.dispatchEvent(&events.CallTerminate{
			BasicCallMeta: basicMeta,
			Reason:        cag.String("reason"),
			Data:          &child,
		})
	case "reject":
		cli.dispatchEvent(&events.CallReject{
			BasicCallMeta: basicMeta,
			Data:          &child,
		})
	default:
		cli.dispatchEvent(&events.UnknownCallEvent{Node: node})
	}
}

// RejectCall reject an incoming call.
func (cli *Client) RejectCall(ctx context.Context, callFrom types.JID, callID string) error {
	ownID := cli.getOwnID()
	if ownID.IsEmpty() {
		return ErrNotLoggedIn
	}
	ownID, callFrom = ownID.ToNonAD(), callFrom.ToNonAD()
	rejectNode := waBinary.Node{
		Tag:     "reject",
		Attrs:   waBinary.Attrs{"call-id": callID, "call-creator": callFrom, "count": "0"},
		Content: nil,
	}
	return cli.sendNode(ctx, waBinary.Node{
		Tag:     "call",
		Attrs:   waBinary.Attrs{"id": cli.GenerateMessageID(), "from": ownID, "to": callFrom},
		Content: []waBinary.Node{rejectNode},
	})
}
