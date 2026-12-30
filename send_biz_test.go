// Copyright (c) 2026 Joseph Fernandes
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package whatsmeow

import (
	"testing"

	"google.golang.org/protobuf/proto"

	waBinary "go.mau.fi/whatsmeow/binary"
	"go.mau.fi/whatsmeow/proto/waE2E"
)

func bizNodes(content []waBinary.Node) (found []waBinary.Node) {
	for _, node := range content {
		if node.Tag == "biz" {
			found = append(found, node)
		}
	}
	return found
}

func wrappedList() *waE2E.Message {
	return &waE2E.Message{DocumentWithCaptionMessage: &waE2E.FutureProofMessage{
		Message: &waE2E.Message{ListMessage: &waE2E.ListMessage{
			Description: proto.String("pick one"),
			ListType:    waE2E.ListMessage_SINGLE_SELECT.Enum(),
		}},
	}}
}

func TestGetMessageContent_KeepsTheCallersBizNode(t *testing.T) {
	callers := []waBinary.Node{{
		Tag:     "biz",
		Content: []waBinary.Node{{Tag: "list", Attrs: waBinary.Attrs{"type": "product_list", "v": "2"}}},
	}}
	content := (&Client{}).getMessageContent(
		waBinary.Node{Tag: "enc"}, wrappedList(), waBinary.Attrs{"type": "media"}, false,
		nodeExtraParams{additionalNodes: &callers},
	)
	found := bizNodes(content)
	if len(found) != 1 {
		t.Fatalf("got %d biz nodes, want only the caller's: %v", len(found), content)
	}
	if listType := found[0].GetChildByTag("list").Attrs["type"]; listType != "product_list" {
		t.Fatalf("list type = %v, want the caller's product_list", listType)
	}
}

func TestGetMessageContent_AddsABizNodeWhenTheCallerHasNone(t *testing.T) {
	others := []waBinary.Node{{Tag: "meta"}}
	content := (&Client{}).getMessageContent(
		waBinary.Node{Tag: "enc"}, wrappedList(), waBinary.Attrs{"type": "media"}, false,
		nodeExtraParams{additionalNodes: &others},
	)
	found := bizNodes(content)
	if len(found) != 1 || found[0].GetChildByTag("list").Attrs["type"] != "single_select" {
		t.Fatalf("biz nodes = %v, want one single_select list", found)
	}
}
