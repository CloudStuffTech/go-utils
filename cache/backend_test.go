package cache

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"
)

type obj struct {
	A string
	N int
}

func startMemcached(t *testing.T) int {
	port := freePort(t)
	startProc(t, "memcached", port, "-p", fmt.Sprint(port), "-l", "127.0.0.1")
	return port
}

type env struct {
	mcPort, rPort int
	mcAddr        string
	redisURL      string
}

func newEnv(t *testing.T) env {
	m := startMemcached(t)
	r := startRedis(t)
	return env{m, r, fmt.Sprintf("127.0.0.1:%d", m), fmt.Sprintf("redis://127.0.0.1:%d/0", r)}
}

func (e env) client(mode string) *MultiClient {
	db := 4
	return NewMultiClientV2(&Config{Prefix: "mmp", MCServer: e.mcAddr, CacheTime: 10, MaxConns: 8, Mode: mode, RedisURL: e.redisURL, RedisDB: &db})
}

// fresh process view: same backends but empty in-memory layer
func rawMC(c *MultiClient, k string) bool { _, err := c.mc.Get(k); return err == nil }
func rawRedis(c *MultiClient, k string) bool {
	if c.rc == nil {
		return false
	}
	ctx, cancel := c.rctx()
	defer cancel()
	return c.rc.Exists(ctx, k).Val() == 1
}

func TestModeMatrix(t *testing.T) {
	e := newEnv(t)
	for _, mode := range []string{"memcache", "dual", "redis-read", "redis"} {
		t.Run(mode, func(t *testing.T) {
			c := e.client(mode)
			if c.Mode() != mode {
				t.Fatalf("mode %s", c.Mode())
			}
			key := "k_" + mode
			full := c.getKeyName(key)
			c.Set(key, obj{"x", 7})
			wantMC := mode != "redis"
			wantR := mode != "memcache"
			if rawMC(c, full) != wantMC || rawRedis(c, full) != wantR {
				t.Fatalf("write placement mc=%v redis=%v", rawMC(c, full), rawRedis(c, full))
			}
			// new client (empty local mem) reads through backend
			c2 := e.client(mode)
			var o obj
			if _, ok := c2.GetWithSet(key, &o); !ok || o.A != "x" || o.N != 7 {
				t.Fatalf("GetWithSet miss/wrong: %+v", o)
			}
			if b, ok := e.client(mode).GetSliceOrBytes(key); !ok || !strings.Contains(string(b.([]byte)), `"x"`) {
				t.Fatal("GetSliceOrBytes")
			}
			// Get() behaviour unchanged: always miss for backend-only keys, no panic
			if _, ok := e.client(mode).Get(key); ok {
				t.Fatal("Get() must keep returning miss")
			}
			// int
			c.SetWithExpire("i_"+mode, int64(42), 100)
			if v, ok := e.client(mode).GetIntWithSet("i_"+mode, 0); !ok || v != 42 {
				t.Fatalf("GetIntWithSet %d %v", v, ok)
			}
			// expiry
			c.SetWithExpire("e_"+mode, obj{"e", 1}, 1)
			time.Sleep(2100 * time.Millisecond)
			c.DelFromMemory("e_" + mode)
			if _, ok := e.client(mode).GetWithSet("e_"+mode, &obj{}); ok {
				t.Fatal("expired key still hit")
			}
			// delete
			c.Delete(key)
			if rawMC(c, full) || rawRedis(c, full) {
				t.Fatal("delete left a copy")
			}
			// counters
			ck := "cnt_" + mode
			if c.IncrementKey(ck, 5) != 5 || c.IncrementKey(ck, 2) != 7 {
				t.Fatalf("incr %s", mode)
			}
			if c.DecrementKey(ck, 3) != 4 || c.DecrementKey(ck, 100) != 0 {
				t.Fatalf("decr floor %s", mode)
			}
			if c.DecrementKey("nokey_"+mode, 1) != 0 || rawRedis(c, c.getKeyName("nokey_"+mode)) || rawMC(c, c.getKeyName("nokey_"+mode)) {
				t.Fatal("DECR on missing key must return 0 and not create")
			}
			// skips
			c.Set(strings.Repeat("k", 300), "v")
			big := strings.Repeat("a", 1<<20+10)
			c.Set("big_"+mode, big)
			if rawMC(c, c.getKeyName("big_"+mode)) || rawRedis(c, c.getKeyName("big_"+mode)) {
				t.Fatal("oversize value stored")
			}
		})
	}
}

func TestRedisReadFallbackToMemcache(t *testing.T) {
	e := newEnv(t)
	old := e.client("memcache") // written before migration, only memcache
	old.Set("legacy", obj{"m", 1})
	c := e.client("redis-read")
	var o obj
	if _, ok := c.GetWithSet("legacy", &o); !ok || o.A != "m" {
		t.Fatal("redis-read must fall back to memcache on redis miss")
	}
	r := e.client("redis")
	if _, ok := r.GetWithSet("legacy", &obj{}); ok {
		t.Fatal("redis mode must not read memcache")
	}
}

func TestDualMemcachePrimaryRead(t *testing.T) {
	e := newEnv(t)
	d := e.client("dual")
	d.Set("only_redis", obj{"r", 1})
	// remove from memcache only: dual reads memcache => miss even though redis has it
	d.mc.Delete(d.getKeyName("only_redis"))
	d.DelFromMemory("only_redis")
	if _, ok := e.client("dual").GetWithSet("only_redis", &obj{}); ok {
		t.Fatal("dual must read memcache only")
	}
}

func TestErrorIsMiss(t *testing.T) {
	// redis & memcache both unreachable: nothing panics, reads miss, writes silently dropped, counters 0
	db := 1
	for _, mode := range []string{"dual", "redis-read", "redis"} {
		c := NewMultiClientV2(&Config{Prefix: "p", MCServer: "127.0.0.1:1", CacheTime: 1, MaxConns: 2, Mode: mode, RedisURL: "redis://127.0.0.1:1/0", RedisDB: &db})
		start := time.Now()
		c.Set("a", 1)
		if _, ok := c.GetWithSet("zz", &obj{}); ok {
			t.Fatal("hit on dead backends")
		}
		if _, ok := c.GetSliceOrBytes("zz"); ok {
			t.Fatal("hit on dead backends")
		}
		c.Delete("a")
		if mode == "redis" && (c.IncrementKey("c", 1) != 0 || c.DecrementKey("c", 1) != 0) {
			t.Fatal("counter on dead redis must be 0")
		}
		if time.Since(start) > 2*time.Second {
			t.Fatalf("%s: too slow on dead backends: %v", mode, time.Since(start))
		}
	}
}

func TestTimeout20ms(t *testing.T) {
	// Redis that accepts but never answers (blackhole): op must return within ~timeout, as a miss
	port := freePort(t)
	ln, err := listen(port)
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	db := 0
	c := NewMultiClientV2(&Config{Prefix: "p", MCServer: "127.0.0.1:1", CacheTime: 1, MaxConns: 2, Mode: "redis", RedisURL: fmt.Sprintf("redis://127.0.0.1:%d/0", port), RedisDB: &db})
	s := time.Now()
	_, ok := c.GetWithSet("k", &obj{})
	d := time.Since(s)
	if ok || d > 250*time.Millisecond {
		t.Fatalf("ok=%v d=%v", ok, d)
	}
	t.Logf("blackhole redis Get returned miss in %v", d)
}

func TestFallbackWhenNoRedisConfigured(t *testing.T) {
	t.Setenv("CACHE_BACKEND", "redis")
	c := NewMultiClient("p", "127.0.0.1:1", 1)
	if c.Mode() != "memcache" || c.GetRedisClient() != nil {
		t.Fatal("must fall back to memcache without redis target")
	}
}

func TestEnvModeAndConstructorCompat(t *testing.T) {
	e := newEnv(t)
	t.Setenv("CACHE_BACKEND", "dual")
	t.Setenv("CACHE_REDIS_URL", e.redisURL)
	t.Setenv("CACHE_REDIS_DB", "9")
	c := NewMultiClient("p", e.mcAddr, 10) // old signature, mode from env
	if c.Mode() != "dual" {
		t.Fatal(c.Mode())
	}
	c.Set("x", 1)
	if c.rc.Options().DB != 9 || !rawRedis(c, "p_x") {
		t.Fatal("env DB/redis write")
	}
}

func ttlOf(c *MultiClient, k string) time.Duration {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	return c.rc.PTTL(ctx, k).Val()
}

func TestTTLOnEverySetAndCounters(t *testing.T) {
	e := newEnv(t)
	c := e.client("redis")
	c.Set("a", obj{"a", 1})
	c.SetWithExpire("b", obj{"b", 1}, 0) // 0 must NOT mean "no expiry" in redis
	c.SetWithExpire("c", obj{"c", 1}, 50)
	for _, k := range []string{"a", "b", "c"} {
		if d := ttlOf(c, c.getKeyName(k)); d <= 0 {
			t.Fatalf("key %s has no TTL (%v)", k, d)
		}
	}
	if d := ttlOf(c, "mmp_a"); d > 360*time.Second || d < 300*time.Second {
		t.Fatalf("default ttl %v, want ~360s", d)
	}
	// IncrementKey on missing key creates val + TTL 360
	if c.IncrementKey("n", 5) != 5 {
		t.Fatal("incr create")
	}
	if d := ttlOf(c, "mmp_n"); d <= 0 || d > 360*time.Second {
		t.Fatalf("counter ttl %v", d)
	}
	// existing key with no TTL (legacy) gets a TTL on incr
	ctx := context.Background()
	c.rc.Set(ctx, "mmp_legacy", "1", 0)
	c.IncrementKey("legacy", 1)
	if ttlOf(c, "mmp_legacy") <= 0 {
		t.Fatal("legacy counter still without TTL")
	}
	// DECR keeps TTL, floors at 0
	c.SetWithExpire("d", 3, 100)
	if c.DecrementKey("d", 10) != 0 {
		t.Fatal("floor")
	}
	if d := ttlOf(c, "mmp_d"); d <= 0 || d > 100*time.Second {
		t.Fatalf("decr lost ttl %v", d)
	}
	if c.DecrementKey("missing", 1) != 0 || c.rc.Exists(ctx, "mmp_missing").Val() != 0 {
		t.Fatal("decr missing must not create")
	}
}

func TestStatsAndKeyFormat(t *testing.T) {
	e := newEnv(t)
	c := e.client("redis")
	c.Set("k", obj{"x", 1})
	c2 := e.client("redis")
	c2.GetWithSet("k", &obj{})    // hit
	c2.GetWithSet("nope", &obj{}) // miss
	c2.GetSliceOrBytes("nope2")   // miss
	st := c2.Stats()["redis"]
	if st.Hits != 1 || st.Misses != 2 || st.Errors != 0 {
		t.Fatalf("stats %+v", st)
	}
	ctx := context.Background()
	raw, err := c.rc.Get(ctx, "mmp_k").Result()
	if err != nil || !strings.Contains(raw, `"A":"x"`) {
		t.Fatalf("key/json format: %q %v", raw, err)
	}
	// dead redis: errors counted, not panics
	db := 1
	d := NewMultiClientV2(&Config{Prefix: "p", MCServer: "127.0.0.1:1", CacheTime: 1, Mode: "redis", RedisURL: "redis://127.0.0.1:1/0", RedisDB: &db})
	d.GetWithSet("z", &obj{})
	if d.Stats()["redis"].Errors != 1 {
		t.Fatalf("errors %+v", d.Stats())
	}
}

func TestAddrPasswordDBAndTimeoutEnv(t *testing.T) {
	port := startRedis(t, "--requirepass", "x")
	t.Setenv("CACHE_REDIS_ADDR", fmt.Sprintf("127.0.0.1:%d", port))
	t.Setenv("CACHE_REDIS_PASSWORD", "x")
	t.Setenv("CACHE_REDIS_DB", "3")
	t.Setenv("CACHE_REDIS_TIMEOUT_MS", "77")
	t.Setenv("CACHE_BACKEND", "redis")
	c := NewMultiClient("p", "127.0.0.1:1", 10)
	if c.Mode() != "redis" || c.rc.Options().DB != 3 || c.rc.Options().ReadTimeout != 77*time.Millisecond {
		t.Fatalf("mode=%s opts=%+v", c.Mode(), c.rc.Options())
	}
	c.Set("x", 1)
	if c.rc.Exists(context.Background(), "p_x").Val() != 1 {
		t.Fatal("write with password failed")
	}
	// per-instance DB wins over env
	db := 9
	c9 := NewMultiClientV2(&Config{Prefix: "p", MCServer: "127.0.0.1:1", CacheTime: 10, RedisDB: &db})
	if c9.rc.Options().DB != 9 {
		t.Fatal("Config.RedisDB must win")
	}
	// default timeout 20ms
	t.Setenv("CACHE_REDIS_TIMEOUT_MS", "")
	if d := NewMultiClient("p", "127.0.0.1:1", 10); d.rc.Options().ReadTimeout != 20*time.Millisecond {
		t.Fatal("default timeout must be 20ms")
	}
	// wrong password = miss, no panic
	t.Setenv("CACHE_REDIS_PASSWORD", "bad")
	b := NewMultiClient("p", "127.0.0.1:1", 10)
	b.Set("q", 1)
	if _, ok := b.GetWithSet("q2", &obj{}); ok {
		t.Fatal("hit with bad password")
	}
}

func TestRedisModeNeverFlushes(t *testing.T) {
	e := newEnv(t)
	c := e.client("redis")
	ctx := context.Background()
	c.rc.Set(ctx, "foreign", "1", 0)
	for i := 0; i < 3; i++ {
		c.Set("x", 1)
		c.Delete("x")
		c.IncrementKey("y", 1)
		c.DecrementKey("y", 1)
	}
	if c.rc.Exists(ctx, "foreign").Val() != 1 {
		t.Fatal("foreign key vanished")
	}
	src, _ := os.ReadFile("cache.go")
	b, _ := os.ReadFile("backend.go")
	if strings.Contains(strings.ToUpper(string(src)+string(b)), "FLUSH") {
		t.Fatal("cache package must not call FLUSHALL/FLUSHDB")
	}
}
