package gateway

import (
	"context"
	"errors"
	"slices"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
	"github.com/lobehub/lobehub-go/internal/bridge"
	"github.com/lobehub/lobehub-go/internal/device"
)

func (s *Server) configurePeers() error {
	secrets := []string{s.cfg.ServiceToken, s.cfg.JWTSecret, s.cfg.AdminToken, s.cfg.ReceiptToken}
	makePool := func(role string, cfg *bridge.Config) (*bridge.Pool, error) {
		if cfg == nil {
			return nil, nil
		}
		if cfg.Role != role || slices.Contains(secrets, cfg.Token) {
			return nil, errors.New("invalid bridge role or reused credential")
		}
		secrets = append(secrets, cfg.Token)
		return bridge.New(*cfg)
	}
	var err error
	s.agentPeer, err = makePool("agent", s.cfg.AgentBridge)
	if err != nil {
		return err
	}
	s.devicePeer, err = makePool("device", s.cfg.DeviceBridge)
	if err != nil {
		return err
	}
	if s.devicePeer != nil {
		if s.cfg.DeviceJournal != "" || s.cfg.ReceiptToken != "" {
			return errors.New("choose one device authority per route")
		}
		device.RegisterRemote(s.ctx, s.mux, s.cfg.ServiceToken, s.devicePeer)
	}
	return nil
}

// There is only one visible publisher. When remote, the operation DO owns
// sequencing and browser replay. A failed bridge must not activate local fanout.
func (s *Server) runRemotePublisher(ctx context.Context, ws *websocket.Conn) {
	ctx, stopWriter := context.WithCancel(ctx)
	defer stopWriter()
	ws.SetReadLimit(maxFrameSize)
	var stream *bridge.Stream
	defer func() {
		if stream != nil {
			stream.Close()
		}
	}()
	for {
		wait := publisherIdle
		if stream == nil {
			wait = writeTimeout
		}
		read, stop := context.WithTimeout(ctx, wait)
		var f frame
		err := wsjson.Read(read, ws, &f)
		stop()
		if err != nil {
			return
		}
		send, cancel := context.WithTimeout(ctx, writeTimeout)
		switch {
		case stream == nil && f.Type == "open" && f.Init != nil:
			init := *f.Init
			if init.RouteVersion == 0 {
				init.RouteVersion = 1
			}
			if init.AgentAuthority != "" && init.AgentAuthority != "edge" || init.RouteVersion != s.cfg.AgentBridge.Version || !validID(init.UserID) || !validID(init.OperationID) || !validID(init.StreamID) {
				err = bridge.ErrProtocol
				break
			}
			stream, err = s.agentPeer.Acquire(init.OperationID, init.UserID, init.StreamID, init.Epoch)
			if err == nil {
				stream.WatchPublisher(stopWriter)
				err = stream.Call(send, "open", init, nil)
			}
		case stream != nil && f.Init == nil && (f.Type == "publish" || f.Type == "end") && validID(f.EventID):
			err = stream.Call(send, "batch", []frame{f}, nil)
		default:
			err = bridge.ErrProtocol
		}
		cancel()
		reply := response{Type: "ack", EventID: f.EventID}
		if err != nil {
			reply = response{Type: "reject", Code: "bridge_rejected"}
		}
		write, done := context.WithTimeout(ctx, writeTimeout)
		writeErr := wsjson.Write(write, ws, reply)
		done()
		if err != nil || writeErr != nil || f.Type == "end" {
			return
		}
	}
}
