package device

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"strconv"
	"strings"

	"github.com/coder/websocket"
	"github.com/redis/go-redis/v9"
)

// The route contains no raw device ID, bearer token, result or arguments.
// Epoch allocation lives on the durable journal shard. Clearing Redis loses
// discovery, never the sequence or the identity of an in-flight write.
type location struct {
	Version      uint64
	Hub          string
	Epoch        uint64
	Capabilities string
}

var claimRoute = redis.NewScript(`
local now = redis.call('TIME')
redis.call('ZREMRANGEBYSCORE',KEYS[2],'-inf',now[1]*1000+math.floor(now[2]/1000))
if redis.call('EXISTS',KEYS[2])==1 then return 0 end
local current=redis.call('GET',KEYS[1])
if current then
  local old=cjson.decode(current)
  if old.Version>tonumber(ARGV[6]) or old.Epoch>=tonumber(ARGV[2]) then return 0 end
  redis.call('PUBLISH',ARGV[4]..old.Hub,ARGV[5]..':'..tostring(old.Epoch))
end
redis.call('SET',KEYS[1],ARGV[1],'PX',ARGV[3])
return 1`)
var maintain = redis.NewScript(`
if redis.call('GET',KEYS[1])~=ARGV[1] then return 0 end
if ARGV[2]=='release' then return redis.call('DEL',KEYS[1]) end
return redis.call('PEXPIRE',KEYS[1],ARGV[2])`)
var fenceWrite = redis.NewScript(`
if redis.call('GET',KEYS[1])~=ARGV[1] then return 0 end
local now = redis.call('TIME')
redis.call('ZADD',KEYS[2],now[1]*1000+math.floor(now[2]/1000)+ARGV[3],ARGV[2])
redis.call('PEXPIRE',KEYS[2],ARGV[3])
return 1`)

func routeID(t Target) string                { return digest(indexKey(t, "")) }
func (c *replicas) routeKey(t Target) string { return c.cfg.Namespace + "device:{" + routeID(t) + "}" }
func (c *replicas) alias(kind, id string) string {
	return c.cfg.Namespace + kind + ":" + digest([]byte(id))
}
func (c *replicas) kicks() string { return c.cfg.Namespace + "replace:" }
func (c *replicas) location(s *session) string {
	raw, _ := json.Marshal(location{s.RouteVersion, c.cfg.InstanceID, s.SessionEpoch, s.CapabilitiesHash})
	return string(raw)
}

func (c *replicas) resolve(parent context.Context, t Target) (location, error) {
	ctx, stop := context.WithTimeout(parent, routeTimeout)
	defer stop()
	var route location
	raw, err := c.cfg.DB.Get(ctx, c.routeKey(t)).Bytes()
	if errors.Is(err, redis.Nil) {
		return route, nil
	}
	if err != nil || json.Unmarshal(raw, &route) != nil || c.members[route.Hub] == nil || route.Epoch == 0 {
		return location{}, errRouting
	}
	return route, nil
}

func (c *replicas) take(s *session) error {
	ctx, stop := context.WithTimeout(s.ctx, routeTimeout)
	defer stop()
	key := c.routeKey(s.Target)
	result, err := claimRoute.Run(ctx, c.cfg.DB, []string{key, key + ":busy"}, c.location(s), s.SessionEpoch, lease.Milliseconds(), c.kicks(), routeID(s.Target), s.RouteVersion).Int()
	if err != nil || result != 1 {
		return errRouting
	}
	if s.socket == nil {
		if err = c.cfg.DB.Set(ctx, c.alias("session", s.id), c.cfg.InstanceID, lease).Err(); err != nil {
			c.discard(key, c.location(s))
			return errRouting
		}
	}
	return nil
}

func (h *Hub) current(s *session, renew bool) bool {
	if s == nil || s.ctx.Err() != nil {
		return false
	}
	c := h.replicas
	if c == nil {
		return true
	}
	ctx, stop := context.WithTimeout(s.ctx, routeTimeout)
	defer stop()
	key := c.routeKey(s.Target)
	if !renew {
		value, err := c.cfg.DB.Get(ctx, key).Result()
		return err == nil && value == c.location(s)
	}
	matched, err := maintain.Run(ctx, c.cfg.DB, []string{key}, c.location(s), lease.Milliseconds()).Int()
	if err != nil || matched != 1 {
		return false
	}
	if s.socket == nil {
		ok, err := c.cfg.DB.PExpire(ctx, c.alias("session", s.id), lease).Result()
		if err != nil || !ok {
			return false
		}
	}
	return true
}

// Block takeover only during the actual write. An uncertain result has
// already been persisted and must not reserve a session lock for its lifetime.
func (h *Hub) fence(parent context.Context, s *session) (func(), bool) {
	c := h.replicas
	if c == nil {
		return func() {}, s.ctx.Err() == nil
	}
	key := c.routeKey(s.Target)
	token := rand.Text()
	ctx, stop := context.WithTimeout(parent, routeTimeout)
	defer stop()
	matched, err := fenceWrite.Run(ctx, c.cfg.DB, []string{key, key + ":busy"}, c.location(s), token, (handshakeTimeout + 2*routeTimeout).Milliseconds()).Int()
	if err != nil || matched != 1 {
		return nil, false
	}
	return func() {
		ctx, stop := context.WithTimeout(h.ctx, routeTimeout)
		defer stop()
		_ = c.cfg.DB.ZRem(ctx, key+":busy", token).Err()
	}, true
}

func (c *replicas) discard(key, value string) {
	select {
	case c.cleanup <- cleanup{key, value}:
	default: // All records still expire, even during a shutdown surge.
	}
}
func (c *replicas) delete(parent context.Context, x cleanup) {
	ctx, stop := context.WithTimeout(parent, routeTimeout)
	defer stop()
	_ = maintain.Run(ctx, c.cfg.DB, []string{x.key}, x.value, "release").Err()
}

func (h *Hub) startRoutes() {
	c := h.replicas
	if c == nil {
		return
	}
	events := c.cfg.DB.Subscribe(h.ctx, c.kicks()+c.cfg.InstanceID)
	start, stop := context.WithTimeout(h.ctx, routeTimeout)
	_, _ = events.Receive(start)
	stop()
	h.wg.Go(func() {
		defer events.Close()
		ch := events.Channel(redis.WithChannelSize(512))
		for {
			select {
			case <-h.ctx.Done():
				return
			case x := <-c.cleanup:
				c.delete(h.ctx, x)
			case msg, ok := <-ch:
				if !ok {
					ch = nil
					continue
				}
				id, epoch, ok := strings.Cut(msg.Payload, ":")
				if !ok {
					continue
				}
				h.mu.Lock()
				if old := h.routes[id]; old != nil && strconv.FormatUint(old.SessionEpoch, 10) == epoch {
					h.remove(old)
					if old.socket != nil {
						h.wg.Go(func() { _ = old.socket.Close(websocket.StatusNormalClosure, "Replaced by new connection") })
					}
				}
				h.mu.Unlock()
			}
		}
	})
}
