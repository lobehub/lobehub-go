package control

import (
	"context"
	"crypto/sha256"
	_ "embed"
	"errors"
	"strconv"
	"strings"

	"connectrpc.com/connect"
	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
	"github.com/redis/go-redis/v9"
	"google.golang.org/protobuf/proto"
)

//go:embed advance.lua
var advanceSource string
var advance = redis.NewScript(advanceSource)

func (s *Store) advance(ctx context.Context, k keys, args ...any) (int64, error) {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	n, err := advance.Run(ctx, s.db, []string{k.prepare, k.head, k.command, k.queue, k.commands, k.command + ":pending"}, args...).Int64()
	if err != nil {
		return 0, unavailable()
	}
	switch n {
	case -1:
		return 0, conflict()
	case -2:
		return 0, alreadyUsed()
	case -3:
		return 0, connect.NewError(connect.CodeFailedPrecondition, errors.New("control preparation expired"))
	}
	return n, nil
}

func (s *Store) Prepare(ctx context.Context, r *connect.Request[v1.ControlIntent]) (*connect.Response[v1.PreparedControl], error) {
	i := r.Msg
	if err := s.check(i); err != nil {
		return nil, err
	}
	k := s.keys(i)
	deadline, err := s.advance(ctx, k, "prepare", s.signedMessage(k.head, i.Previous), i.Ref, s.binding(i), s.signedMessage(k.prepare, i), candidateLife.Milliseconds(), i.Previous.Revision)
	if err != nil {
		return nil, err
	}
	dup := deadline <= 0
	if deadline < 0 {
		deadline = -deadline
	}
	return connect.NewResponse(&v1.PreparedControl{Ref: i.Ref, Duplicate: dup, ExpiresAtMs: deadline}), nil
}

func (s *Store) Publish(ctx context.Context, r *connect.Request[v1.ControlReceipt]) (*connect.Response[v1.ControlHead], error) {
	receipt := r.Msg
	i, h := receipt.Intent, receipt.Head
	if err := s.check(i); err != nil {
		return nil, err
	}
	p := i.Previous
	if !safeHead(h) || h.Revision != p.Revision+1 || h.Ref != i.Ref || h.Generation < p.Generation || h.Epoch < p.Epoch || h.AcceptedSeq < p.AcceptedSeq ||
		len(receipt.Command) > maxCommandSize {
		return nil, invalid()
	}
	retire := "0"
	switch receipt.Phase {
	case "parked", "committed":
		retire = "1"
	case "queued", "claimed", "dispatched":
	default:
		return nil, invalid()
	}
	k := s.keys(i)
	var command []byte
	if len(receipt.Command) > 0 {
		c := new(v1.Command)
		if h.AcceptedSeq <= p.AcceptedSeq || proto.Unmarshal(receipt.Command, c) != nil || c.Seq != h.AcceptedSeq || !kindRE.MatchString(c.Kind) || len(c.CommandId) > 512 || c.CommandId == "" || c.Action.GetReceipt() != nil {
			return nil, invalid()
		}
		command = s.sign(k.commands+":"+strconv.FormatUint(c.Seq, 10), receipt.Command)
	}
	// The same head cannot designate a second command. Restore changes the
	// delivery mode, never its identity or the permission to advance old epochs.
	digest := sha256.Sum256(append([]byte(receipt.Phase+"\x00"), receipt.Command...))
	restore := "0"
	if receipt.Restore {
		restore = "1"
	}
	_, err := s.advance(ctx, k, "publish", s.signedMessage(k.head, p), i.Ref, s.binding(i), s.signedMessage(k.prepare, i),
		s.signedMessage(k.head, h), restore, h.Revision, h.AcceptedSeq, command, maxLife.Milliseconds(), idleLife.Milliseconds(),
		digest[:], retire, maxCommands, p.AcceptedSeq)
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(h), nil
}

// Read one consistent page. An absent prefix forces a fresh host projection.
// The authenticated caller can never mistake an empty result for acceptance.
var inspect = redis.NewScript(`
local h=redis.call('HGET',KEYS[1],'head') or ''
local result={h,redis.call('GET',KEYS[2]) or ''}
if #h==0 or redis.call('HGET',KEYS[1],'retired')=='1' then return result end
for i=1,#ARGV do
 local v=redis.call('HGET',KEYS[3],ARGV[i])
 if not v then break end
 table.insert(result,v)
end
return result`)

func (s *Store) Inspect(ctx context.Context, r *connect.Request[v1.ControlLookup]) (*connect.Response[v1.ControlPage], error) {
	in := r.Msg
	if err := s.checkKey(in.Key); err != nil {
		return nil, err
	}
	if in.Limit > maxCommands || in.AfterSeq > maxExact || (in.RequestKey != "" && !digestRE.MatchString(in.RequestKey)) {
		return nil, invalid()
	}
	k := s.keys(&v1.ControlIntent{Key: in.Key, RequestKey: in.RequestKey})
	args := make([]any, in.Limit)
	for n := range args {
		args[n] = in.AfterSeq + uint64(n) + 1
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	got, err := inspect.Run(ctx, s.db, []string{k.head, k.command, k.commands}, args...).StringSlice()
	if err != nil || len(got) < 2 {
		return nil, unavailable()
	}
	page := &v1.ControlPage{}
	if got[1] != "" {
		binding, ok := s.verify(k.command, got[1])
		if !ok {
			return nil, corrupt()
		}
		if strings.HasPrefix(string(binding), in.Key.TurnId+"\n") {
			page.AcceptedDigest = strings.TrimPrefix(string(binding), in.Key.TurnId+"\n")
			if !digestRE.MatchString(page.AcceptedDigest) {
				return nil, corrupt()
			}
		}
	}
	if got[0] == "" {
		page.MissingPrefix = true
		return connect.NewResponse(page), nil
	}
	raw, ok := s.verify(k.head, got[0])
	h := new(v1.ControlHead)
	if !ok || proto.Unmarshal(raw, h) != nil || !safeHead(h) {
		return nil, corrupt()
	}
	page.Head = h
	for index, record := range got[2:] {
		n := in.AfterSeq + uint64(index) + 1
		if n > h.AcceptedSeq {
			break
		}
		b, ok := s.verify(k.commands+":"+strconv.FormatUint(n, 10), record)
		if !ok {
			return nil, corrupt()
		}
		page.Commands = append(page.Commands, b)
	}
	page.MissingPrefix = uint64(len(page.Commands)) < uint64(in.Limit) && in.AfterSeq+uint64(len(page.Commands)) < h.AcceptedSeq
	return connect.NewResponse(page), nil
}

// A lease only delays redelivery. Publish removes the exact intent, and an
// expired preparation has no authority if its host transaction never committed.
var lease = redis.NewScript(`
local t=redis.call('TIME')
local now=t[1]*1000+math.floor(t[2]/1000)
local keys=redis.call('ZRANGEBYSCORE',KEYS[1],'-inf',now,'LIMIT',0,ARGV[1])
for _,key in ipairs(keys) do redis.call('ZADD',KEYS[1],now+30000,key) end
return keys`)

func (s *Store) ClaimPending(ctx context.Context, r *connect.Request[v1.PendingRequest]) (*connect.Response[v1.PendingControls], error) {
	req := r.Msg
	if req.DeploymentId != s.deployment {
		return nil, denied()
	}
	if req.Shard >= partitions || req.Limit == 0 || req.Limit > 64 {
		return nil, invalid()
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	prefix := s.prefix(req.Shard)
	queue := prefix + "due"
	keys, err := lease.Run(ctx, s.db, []string{queue}, req.Limit).StringSlice()
	if err != nil {
		return nil, unavailable()
	}
	out := new(v1.PendingControls)
	if len(keys) == 0 {
		return connect.NewResponse(out), nil
	}
	for _, name := range keys {
		id, ok := strings.CutPrefix(name, prefix+"pending:")
		if !ok || !digestRE.MatchString(id) {
			return nil, corrupt()
		}
	}
	records, err := s.db.MGet(ctx, keys...).Result()
	if err != nil {
		return nil, unavailable()
	}
	for n, raw := range records {
		if raw == nil {
			if err := removeAbsent.Run(ctx, s.db, []string{queue, keys[n]}).Err(); err != nil {
				return nil, unavailable()
			}
			continue
		}
		record, ok := raw.(string)
		if !ok {
			return nil, corrupt()
		}
		body, ok := s.verify(keys[n], record)
		i := new(v1.ControlIntent)
		if !ok || proto.Unmarshal(body, i) != nil || s.check(i) != nil || s.keys(i).prepare != keys[n] {
			return nil, corrupt()
		}
		out.Items = append(out.Items, i)
	}
	return connect.NewResponse(out), nil
}

var removeAbsent = redis.NewScript("if redis.call('EXISTS',KEYS[2])==0 then redis.call('ZREM',KEYS[1],KEYS[2]) end return 1")

func (s *Store) Release(ctx context.Context, r *connect.Request[v1.ControlRelease]) (*connect.Response[v1.ControlReleased], error) {
	if err := s.checkKey(r.Msg.Key); err != nil {
		return nil, err
	}
	if !safeHead(r.Msg.Through) || r.Msg.Through.Revision == 0 {
		return nil, invalid()
	}
	k := s.keys(&v1.ControlIntent{Key: r.Msg.Key, Ref: r.Msg.Through.Ref})
	removed, err := s.advance(ctx, k, "release", s.signedMessage(k.head, r.Msg.Through))
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(&v1.ControlReleased{Removed: removed == 1}), nil
}
