// Copyright (c) 2026 Tulir Asokan
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package whatsmeow

import (
	"context"
	"crypto/cipher"
	"crypto/sha256"
	"encoding/binary"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
	"golang.org/x/crypto/hkdf"

	waBinary "go.mau.fi/whatsmeow/binary"
	"go.mau.fi/whatsmeow/socket"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/util/gcmutil"
	waLog "go.mau.fi/whatsmeow/util/log"
)

const wireTimeout = 5 * time.Second

var (
	ownPN  = types.JID{User: "100", Device: 7, Server: types.DefaultUserServer}
	ownLID = types.JID{User: "200", Device: 7, Server: types.HiddenUserServer}
)

// wire is the server end of a client's socket. It decodes what the client sends and
// lets the test send nodes back, so tests check what actually leaves the client.
type wire struct {
	t        *testing.T
	conn     *websocket.Conn
	readKey  cipher.AEAD
	writeKey cipher.AEAD
	Sent     chan *waBinary.Node

	writeLock  sync.Mutex
	writeCount uint32
}

func frameIV(count uint32) []byte {
	iv := make([]byte, 12)
	binary.BigEndian.PutUint32(iv[8:], count)
	return iv
}

func newDevice() *store.Device {
	device := *store.NoopDevice
	noop := &store.NoopStore{}
	device.ID, device.LID = &ownPN, ownLID
	device.Identities, device.Sessions, device.PreKeys, device.SenderKeys = noop, noop, noop, noop
	device.LIDs, device.Contacts, device.PrivacyTokens, device.EventBuffer = noop, noop, noop, noop
	return &device
}

// connectWire gives cli a real socket to a local server and runs its receive loop.
// The noise handshake is skipped: both ends derive the keys from the starting salt.
func connectWire(t *testing.T, cli *Client) *wire {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	keyStream := hkdf.New(sha256.New, nil, []byte(socket.NoiseStartPattern), nil)
	var clientWrite, clientRead [32]byte
	_, _ = io.ReadFull(keyStream, clientWrite[:])
	_, _ = io.ReadFull(keyStream, clientRead[:])
	w := &wire{t: t, Sent: make(chan *waBinary.Node, 1024)}
	w.readKey, _ = gcmutil.Prepare(clientWrite[:])
	w.writeKey, _ = gcmutil.Prepare(clientRead[:])

	accepted := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		conn, err := websocket.Accept(rw, r, &websocket.AcceptOptions{InsecureSkipVerify: true})
		if err != nil {
			t.Errorf("accept websocket: %v", err)
			return
		}
		conn.SetReadLimit(socket.FrameMaxSize)
		w.conn = conn
		close(accepted)
		w.readFrames(ctx)
	}))

	fs := socket.NewFrameSocket(waLog.Noop, server.Client())
	fs.URL = server.URL
	fs.Header = nil
	if err := fs.Connect(ctx); err != nil {
		t.Fatalf("connect: %v", err)
	}
	<-accepted
	queue := make(chan *waBinary.Node, handlerQueueSize)
	handshake := socket.NewNoiseHandshake()
	handshake.Start(socket.NoiseStartPattern, nil)
	noise, err := handshake.Finish(fs, cli.makeFrameHandler(queue), func(context.Context, *socket.NoiseSocket, bool) {})
	if err != nil {
		t.Fatalf("noise socket: %v", err)
	}
	cli.socketLock.Lock()
	cli.socket = noise
	cli.socketLock.Unlock()
	loopDone := make(chan struct{})
	go cli.handlerQueueLoop(ctx, ctx, queue, loopDone)
	t.Cleanup(func() {
		cancel()
		<-loopDone
		noise.Stop(true, false)
		server.Close()
	})
	return w
}

func (w *wire) readFrames(ctx context.Context) {
	for count := uint32(0); ; count++ {
		_, frame, err := w.conn.Read(ctx)
		if err != nil {
			return
		}
		plaintext, err := w.readKey.Open(nil, frameIV(count), frame[socket.FrameLengthSize:], nil)
		if err != nil {
			w.t.Errorf("open client frame: %v", err)
			return
		}
		unpacked, err := waBinary.Unpack(plaintext)
		if err != nil {
			w.t.Errorf("unpack client frame: %v", err)
			return
		}
		node, err := waBinary.Unmarshal(unpacked)
		if err != nil {
			w.t.Errorf("decode client node: %v", err)
			return
		}
		w.Sent <- node
	}
}

// Send delivers a node to the client as the server would.
func (w *wire) Send(node waBinary.Node) {
	w.t.Helper()
	payload, err := waBinary.Marshal(node)
	if err != nil {
		w.t.Fatalf("encode node: %v", err)
	}
	w.writeLock.Lock()
	defer w.writeLock.Unlock()
	sealed := w.writeKey.Seal(nil, frameIV(w.writeCount), payload, nil)
	w.writeCount++
	size := len(sealed)
	frame := append([]byte{byte(size >> 16), byte(size >> 8), byte(size)}, sealed...)
	if err = w.conn.Write(context.Background(), websocket.MessageBinary, frame); err != nil {
		w.t.Fatalf("send node: %v", err)
	}
}

// Next returns the next node the client sent.
func (w *wire) Next() *waBinary.Node {
	w.t.Helper()
	select {
	case node := <-w.Sent:
		return node
	case <-time.After(wireTimeout):
		w.t.Fatal("the client sent nothing")
		return nil
	}
}
