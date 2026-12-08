// go-redis against NameoKV: commands, pipelines, TxPipelined with WATCH,
// scripts, pub/sub, blocking pops and the scan iterator.
package compat

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sort"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

func client(t *testing.T) *redis.Client {
	t.Helper()
	port := os.Getenv("NAMEOKV_PORT")
	if port == "" {
		port = "6390"
	}
	c := redis.NewClient(&redis.Options{Addr: "127.0.0.1:" + port})
	t.Cleanup(func() { c.Close() })
	return c
}

// ok returns v, and fails the test (by panicking) if err is set.
func ok[T any](v T, err error) T {
	if err != nil {
		panic(err)
	}
	return v
}

func eq[T comparable](t *testing.T, got, want T) {
	t.Helper()
	if got != want {
		t.Fatalf("got %v, want %v", got, want)
	}
}

var ctx = context.Background()

func TestStrings(t *testing.T) {
	r := client(t)
	r.FlushAll(ctx)
	ok(r.Set(ctx, "a", "1", time.Minute).Result())
	eq(t, ok(r.Get(ctx, "a").Result()), "1")
	if d := ok(r.TTL(ctx, "a").Result()); d <= 0 {
		t.Fatalf("ttl %v", d)
	}
	eq(t, ok(r.SetNX(ctx, "a", "2", 0).Result()), false)
	eq(t, ok(r.IncrBy(ctx, "n", 3).Result()), int64(3))
	if _, err := r.Get(ctx, "missing").Result(); !errors.Is(err, redis.Nil) {
		t.Fatalf("want redis.Nil, got %v", err)
	}
}

func TestCollections(t *testing.T) {
	r := client(t)
	r.FlushAll(ctx)
	ok(r.HSet(ctx, "h", "f1", "a", "f2", "b").Result())
	eq(t, len(ok(r.HGetAll(ctx, "h").Result())), 2)
	ok(r.RPush(ctx, "l", "x", "y", "z").Result())
	eq(t, ok(r.LIndex(ctx, "l", -1).Result()), "z")
	ok(r.SAdd(ctx, "s", "a", "b").Result())
	eq(t, ok(r.SCard(ctx, "s").Result()), int64(2))
	ok(r.ZAdd(ctx, "z", redis.Z{Score: 1, Member: "a"}, redis.Z{Score: 2, Member: "b"}).Result())
	zs := ok(r.ZRangeArgsWithScores(ctx, redis.ZRangeArgs{Key: "z", Start: 0, Stop: -1, Rev: true}).Result())
	eq(t, fmt.Sprint(zs), "[{2 b} {1 a}]")
	eq(t, ok(r.ZRank(ctx, "z", "b").Result()), int64(1))
}

func TestPipelineAndTx(t *testing.T) {
	r := client(t)
	r.FlushAll(ctx)
	cmds := ok(r.Pipelined(ctx, func(p redis.Pipeliner) error {
		for i := 0; i < 100; i++ {
			p.Incr(ctx, "ctr")
		}
		return nil
	}))
	eq(t, cmds[99].(*redis.IntCmd).Val(), int64(100))

	r.Set(ctx, "bal", 10, 0)
	err := r.Watch(ctx, func(tx *redis.Tx) error {
		n := ok(tx.Get(ctx, "bal").Int())
		r.Set(ctx, "bal", 50, 0) // concurrent write
		_, err := tx.TxPipelined(ctx, func(p redis.Pipeliner) error {
			p.Set(ctx, "bal", n-1, 0)
			return nil
		})
		return err
	}, "bal")
	if !errors.Is(err, redis.TxFailedErr) {
		t.Fatalf("want TxFailedErr, got %v", err)
	}
	eq(t, ok(r.Get(ctx, "bal").Result()), "50")
}

func TestScript(t *testing.T) {
	r := client(t)
	r.FlushAll(ctx)
	r.ScriptFlush(ctx)
	s := redis.NewScript(`return redis.call('incrby', KEYS[1], ARGV[1])`)
	eq(t, ok(s.Run(ctx, r, []string{"k"}, 2).Int()), 2)
	eq(t, ok(s.Run(ctx, r, []string{"k"}, 2).Int()), 4)
}

func TestPubSub(t *testing.T) {
	r := client(t)
	sub := r.Subscribe(ctx, "ch")
	defer sub.Close()
	ok(sub.Receive(ctx))
	eq(t, ok(r.Publish(ctx, "ch", "hello").Result()), int64(1))
	msg := ok(sub.ReceiveMessage(ctx))
	eq(t, msg.Payload, "hello")
}

func TestBlockingPop(t *testing.T) {
	r := client(t)
	r.FlushAll(ctx)
	go func() {
		time.Sleep(50 * time.Millisecond)
		r.LPush(ctx, "q", "job")
	}()
	got := ok(r.BRPop(ctx, 2*time.Second, "q").Result())
	eq(t, fmt.Sprint(got), "[q job]")
}

func TestScan(t *testing.T) {
	r := client(t)
	r.FlushAll(ctx)
	for i := 0; i < 300; i++ {
		r.Set(ctx, fmt.Sprintf("k:%d", i), i, 0)
	}
	var keys []string
	it := r.Scan(ctx, 0, "k:*", 40).Iterator()
	for it.Next(ctx) {
		keys = append(keys, it.Val())
	}
	ok(0, it.Err())
	sort.Strings(keys)
	eq(t, len(keys), 300)
}
