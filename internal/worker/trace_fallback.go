package worker

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"strconv"
	"time"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
	"github.com/redis/go-redis/v9"
	"google.golang.org/protobuf/proto"
)

// The normal bbolt sender batches and retires records. If it disappears
// before the host ACK, any live worker can submit the exact original. The
// schedule is partitioned and independent of the business checkpoint. No
// owner loads diagnostic history to acquire, execute or commit a turn.
const (
	backupPartitions = 8
	backupBudget     = 16 << 20 // signed payload bytes per partition
)

func (c *sharedJournal) partition(id byte) string {
	return c.prefix + "{" + fingerprint([]byte(c.deployment))[:16] + "." + strconv.Itoa(int(id)%backupPartitions) + "}:"
}
func (c *sharedJournal) backupKeys(n byte) []string {
	prefix := c.partition(n) + "trace:"
	return []string{prefix + "due", prefix + "bytes"}
}
func backupID(key []byte, n int) []byte {
	return binary.BigEndian.AppendUint32(bytes.Clone(key), uint32(n+sha256.Size))
}
func backupKey(due string, id []byte) string {
	return due + ":" + hex.EncodeToString(id)
}
func (c *sharedJournal) backupArgs(keys []string, args []any, operation string, records []traceRecord) ([]string, []any) {
	op := sum([]byte(operation))
	schedule := c.backupKeys(op[0])
	keys = append(keys, schedule...)
	args = append(args, backupBudget)
	for _, r := range records {
		member := backupID(traceKey(op, r), len(r.data))
		key := backupKey(schedule[0], member)
		keys = append(keys, key)
		args = append(args, member, c.signed(key, r.data))
	}
	return keys, args
}

var pickBackup = redis.NewScript(`
local now=redis.call('TIME')
local at=now[1]*1000+math.floor(now[2]/1000)
local result=redis.call('ZRANGEBYSCORE',KEYS[1],'-inf',at,'LIMIT',0,1)
if #result==0 then return nil end
redis.call('ZADD',KEYS[1],at+30000,result[1])
return result[1]
`)
var dropBackup = redis.NewScript(`
local released=0
for i=3,#KEYS do
 local offset=2*(i-3)
 if redis.call('ZREM',KEYS[1],ARGV[offset+1])==1 then
  redis.call('UNLINK',KEYS[i])
  released=released+tonumber(ARGV[offset+2])
 end
end
if released>0 then
  if redis.call('ZCARD',KEYS[1])==0 then redis.call('DEL',KEYS[2])
  elseif redis.call('DECRBY',KEYS[2],released)<0 then redis.call('DEL',KEYS[2]) end
end
return released
`)

const backupIDSize = 2*sha256.Size + 9 + 4

func (c *sharedJournal) confirmed(ctx context.Context, ids [][]byte) {
	if len(ids) == 0 {
		return
	}
	keys := c.backupKeys(ids[0][0])
	args := make([]any, 0, len(ids)*2)
	for _, id := range ids {
		if len(id) != backupIDSize || id[0] != ids[0][0] {
			return
		}
		keys = append(keys, backupKey(keys[0], id))
		args = append(args, id, binary.BigEndian.Uint32(id[len(id)-4:]))
	}
	call, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	// A lost cleanup is safe. The idempotent host may see a late duplicate.
	_ = dropBackup.Run(call, c.db, keys, args...).Err()
}
func (s *Service) recoverOne(parent context.Context, partition byte) bool {
	c := s.shared
	due := c.backupKeys(partition)[0]
	ctx, cancel := context.WithTimeout(parent, checkpointTimeout)
	defer cancel()
	raw, err := pickBackup.Run(ctx, c.db, []string{due}).Text()
	if err != nil {
		return false
	}
	id := []byte(raw)
	if len(id) != backupIDSize || id[0]%backupPartitions != partition%backupPartitions {
		c.db.ZRem(ctx, due, id)
		c.missedBackups.Add(1)
		return false
	}
	key := backupKey(due, id)
	blob, err := c.db.Get(ctx, key).Bytes()
	if err != nil && !errors.Is(err, redis.Nil) {
		return false
	}
	data, valid := c.verify(key, blob)
	b := new(v1.TraceBatch)
	// Only a signed, immutable, single-step batch is eligible. In
	// particular a lost terminal is handled by host reconciliation.
	if !valid || len(data) < 2 || data[0] != 1 || proto.Unmarshal(data[1:], b) != nil || len(b.Steps) != 1 || b.OperationId == "" || b.OperationId != b.TurnId ||
		!bytes.Equal(backupID(traceKey(sum([]byte(b.OperationId)), traceRecord{b.Steps[0].Seq, data}), len(data)), id) {
		c.missedBackups.Add(1)
		c.confirmed(parent, [][]byte{id})
		return true
	}
	d := traceDelivery{batch: b}
	if err := d.send(parent, s); err != nil {
		s.metrics.uploadErrors.Add(1)
		// FailedPrecondition can mean the new owner's Sync receipt is still
		// in flight. Keep retrying until a host ACK or the payload's expiry.
		return false
	}
	c.recoveredBackups.Add(1)
	c.confirmed(parent, [][]byte{id})
	return true
}
func (s *Service) recoverDiagnostics(ctx context.Context) {
	defer s.wg.Done()
	tick := time.NewTicker(500 * time.Millisecond)
	defer tick.Stop()
	var p byte
	for {
		select {
		case <-ctx.Done():
			return
		case <-s.stop:
			return
		case <-tick.C:
			for i := 0; i < 32; i++ {
				if !s.recoverOne(ctx, p) {
					break
				}
			}
			p = (p + 1) % backupPartitions
		}
	}
}
