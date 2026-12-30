// Copyright (c) 2026 Tulir Asokan
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package whatsmeow

import (
	"context"
	"encoding/binary"
	"maps"
	"sync"
	"testing"
	"time"

	"go.mau.fi/libsignal/ecc"
	"go.mau.fi/libsignal/keys/identity"
	"go.mau.fi/libsignal/keys/prekey"
	"go.mau.fi/libsignal/protocol"
	"go.mau.fi/libsignal/util/optional"

	waBinary "go.mau.fi/whatsmeow/binary"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/util/keys"
)

const concurrentPairs = 200

var (
	alice = types.JID{User: "111", Server: types.HiddenUserServer}
	bob   = types.JID{User: "222", Server: types.HiddenUserServer}
)

type trustingIdentities struct{ store.NoopStore }

func (*trustingIdentities) IsTrustedIdentity(context.Context, string, [32]byte) (bool, error) {
	return true, nil
}

// slowSessions answers like a database: every read takes a round trip, which is what
// gives two encryptions the time to read the same ratchet step.
type slowSessions struct {
	store.NoopStore
	lock     sync.Mutex
	sessions map[string][]byte
}

func (s *slowSessions) GetManySessions(_ context.Context, addresses []string) (map[string][]byte, error) {
	s.lock.Lock()
	found := make(map[string][]byte, len(addresses))
	for _, address := range addresses {
		found[address] = s.sessions[address]
	}
	s.lock.Unlock()
	time.Sleep(time.Millisecond)
	return found, nil
}

func (s *slowSessions) GetSession(ctx context.Context, address string) ([]byte, error) {
	found, err := s.GetManySessions(ctx, []string{address})
	return found[address], err
}

func (s *slowSessions) HasSession(_ context.Context, address string) (bool, error) {
	s.lock.Lock()
	defer s.lock.Unlock()
	return s.sessions[address] != nil, nil
}

func (s *slowSessions) PutSession(ctx context.Context, address string, session []byte) error {
	return s.PutManySessions(ctx, map[string][]byte{address: session})
}

func (s *slowSessions) PutManySessions(_ context.Context, sessions map[string][]byte) error {
	s.lock.Lock()
	defer s.lock.Unlock()
	maps.Copy(s.sessions, sessions)
	return nil
}

func newEncryptingClient() *Client {
	device := newDevice()
	device.IdentityKey, device.RegistrationID = keys.NewKeyPair(), 5
	device.Identities = &trustingIdentities{}
	device.Sessions = &slowSessions{sessions: map[string][]byte{}}
	return NewClient(device, nil)
}

// peerKeys is what the server hands out for one device.
type peerKeys struct {
	identity *keys.KeyPair
	signed   *keys.PreKey
	oneTime  *keys.PreKey
}

func newPeerKeys(preKeyID uint32) peerKeys {
	peer := keys.NewKeyPair()
	return peerKeys{identity: peer, signed: peer.CreateSignedPreKey(1), oneTime: keys.NewPreKey(preKeyID)}
}

func (p peerKeys) bundle() *prekey.Bundle {
	return prekey.NewBundle(99, 0, optional.NewOptionalUint32(p.oneTime.KeyID), p.signed.KeyID,
		ecc.NewDjbECPublicKey(*p.oneTime.Pub), ecc.NewDjbECPublicKey(*p.signed.Pub), *p.signed.Signature,
		identity.NewKey(ecc.NewDjbECPublicKey(*p.identity.Pub)))
}

func (p peerKeys) node(jid types.JID) waBinary.Node {
	return waBinary.Node{Tag: "user", Attrs: waBinary.Attrs{"jid": jid}, Content: []waBinary.Node{
		{Tag: "registration", Content: binary.BigEndian.AppendUint32(nil, 99)},
		{Tag: "identity", Content: p.identity.Pub[:]},
		preKeyToNode(p.oneTime),
		preKeyToNode(p.signed),
	}}
}

func startSession(t *testing.T, cli *Client, jid types.JID, peer peerKeys) {
	t.Helper()
	if _, _, err := cli.encryptMessageForDevice(context.Background(), []byte("first"), jid, peer.bundle(), nil, nil); err != nil {
		t.Fatalf("start session with %s: %v", jid, err)
	}
}

func preKeyMessageOf(t *testing.T, enc *waBinary.Node) *protocol.PreKeySignalMessage {
	t.Helper()
	serializer := store.SignalProtobufSerializer
	message, err := protocol.NewPreKeySignalMessageFromBytes(enc.Content.([]byte), serializer.PreKeySignalMessage, serializer.SignalMessage)
	if err != nil {
		t.Fatalf("parse ciphertext: %v", err)
	}
	return message
}

func counterOf(t *testing.T, enc *waBinary.Node) uint32 {
	t.Helper()
	return preKeyMessageOf(t, enc).WhisperMessage().Counter()
}

func (cli *Client) encryptOne(t *testing.T, jid types.JID) *waBinary.Node {
	enc, _, err := cli.encryptMessageForDevice(context.Background(), []byte("one"), jid, nil, nil, nil)
	if err != nil {
		t.Errorf("encrypt for %s: %v", jid, err)
	}
	return enc
}

func (cli *Client) encryptBatch(t *testing.T, jid types.JID) *waBinary.Node {
	nodes, _, err := cli.encryptMessageForDevices(context.Background(), []types.JID{jid}, "ID", []byte("batch"), nil, nil)
	if err != nil || len(nodes) != 1 {
		t.Errorf("encrypt batch for %s: %d nodes, %v", jid, len(nodes), err)
		return nil
	}
	return &nodes[0].GetChildren()[0]
}

// A repeated counter makes the peer drop the second message, or ask for the call key again.
func assertCountersNeverRepeat(t *testing.T, cli *Client, first, second func(*testing.T, types.JID) *waBinary.Node) {
	t.Helper()
	startSession(t, cli, alice, newPeerKeys(7))
	seen := map[uint32]bool{0: true}
	for range concurrentPairs {
		var pair [2]*waBinary.Node
		var wait sync.WaitGroup
		wait.Go(func() { pair[0] = first(t, alice) })
		wait.Go(func() { pair[1] = second(t, alice) })
		wait.Wait()
		for _, enc := range pair {
			if enc == nil {
				t.FailNow()
			}
			counter := counterOf(t, enc)
			if seen[counter] {
				t.Fatalf("counter %d was used twice", counter)
			}
			seen[counter] = true
		}
	}
}

func TestEncryptMessageForDevice_DoesNotReuseCounter(t *testing.T) {
	cli := newEncryptingClient()
	assertCountersNeverRepeat(t, cli, cli.encryptOne, cli.encryptOne)
}

func TestEncryptMessageForDevices_DoesNotReuseCounter(t *testing.T) {
	cli := newEncryptingClient()
	assertCountersNeverRepeat(t, cli, cli.encryptBatch, cli.encryptOne)
}

func waitFor(t *testing.T, done <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-done:
	case <-time.After(wireTimeout):
		t.Fatalf("%s did not finish", what)
	}
}

func TestEncryptMessageForDevices_FetchesPreKeysUnlocked(t *testing.T) {
	cli := newEncryptingClient()
	server := connectWire(t, cli)
	startSession(t, cli, alice, newPeerKeys(7))

	var batch *waBinary.Node
	batchDone := make(chan struct{})
	go func() {
		defer close(batchDone)
		batch = cli.encryptBatch(t, bob)
	}()
	request := server.Next()

	othersDone := make(chan struct{})
	go func() {
		defer close(othersDone)
		cli.encryptOne(t, alice)
		startSession(t, cli, bob, newPeerKeys(8))
	}()
	waitFor(t, othersDone, "encrypting while the prekeys of another batch are being fetched")

	server.Send(waBinary.Node{
		Tag:     "iq",
		Attrs:   waBinary.Attrs{"id": request.Attrs["id"], "type": "result", "from": types.ServerJID},
		Content: []waBinary.Node{{Tag: "list", Content: []waBinary.Node{newPeerKeys(9).node(bob)}}},
	})
	waitFor(t, batchDone, "the batch")
	message := preKeyMessageOf(t, batch)
	if preKeyID := message.PreKeyID().Value; preKeyID != 8 || message.WhisperMessage().Counter() != 1 {
		t.Errorf("prekey %d, counter %d: the session that already existed was replaced", preKeyID, message.WhisperMessage().Counter())
	}
}

// The peer sends its keys in a retry receipt because its session is broken.
func TestRetry_BundleReplacesExistingSession(t *testing.T) {
	cli := newEncryptingClient()
	startSession(t, cli, alice, newPeerKeys(7))
	enc, _, err := cli.encryptRetryForDevice(context.Background(), []byte("retry"), alice, newPeerKeys(8).bundle(), waBinary.Attrs{})
	if err != nil {
		t.Fatal(err)
	}
	message := preKeyMessageOf(t, enc)
	if message.PreKeyID().Value != 8 || message.WhisperMessage().Counter() != 0 {
		t.Errorf("prekey %d, counter %d: want a new session", message.PreKeyID().Value, message.WhisperMessage().Counter())
	}
}

func TestSendMessage_DoesNotDeadlock(t *testing.T) {
	cli := newEncryptingClient()
	server := connectWire(t, cli)
	startSession(t, cli, alice, newPeerKeys(7))
	cli.userDevicesCache[alice] = deviceCache{devices: []types.JID{alice}}
	cli.userDevicesCache[ownLID.ToNonAD()] = deviceCache{devices: []types.JID{ownLID}}
	cli.userDevicesCache[ownPN.ToNonAD()] = deviceCache{devices: []types.JID{ownPN}}

	sent := make(chan struct{})
	go func() {
		defer close(sent)
		if _, err := cli.SendMessage(context.Background(), alice, &waE2E.Message{Conversation: new("hi")}); err != nil {
			t.Errorf("send: %v", err)
		}
	}()
	message := server.Next()
	server.Send(waBinary.Node{Tag: "ack", Attrs: waBinary.Attrs{"id": message.Attrs["id"], "class": "message", "from": alice, "t": "1700000000"}})
	waitFor(t, sent, "SendMessage")
}
