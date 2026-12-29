package cache

import (
	"context"
	"errors"
	"log"
	"net"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/bradfitz/gomemcache/memcache"
	"github.com/redis/go-redis/v9"
)

// Backend modes (env CACHE_BACKEND, Rule 3 of the Redis HA contract).
const (
	BackendMemcache  = "memcache"   // default: exactly today's behaviour
	BackendDual      = "dual"       // read memcache; write memcache + Redis
	BackendRedisRead = "redis-read" // read Redis, on miss memcache; write both
	BackendRedis     = "redis"      // Redis only
)

const (
	maxValueSize = 1 << 20 // memcache item limit: bigger values are skipped
	maxKeyLen    = 250
)

// incrScript: memcache-like INCR as used by IncrementKey: existing key -> INCRBY (keeps TTL),
// missing key -> SET val EX ttl and return val. Atomic.
var incrScript = redis.NewScript(`
if redis.call('EXISTS', KEYS[1]) == 1 then
  local n = redis.call('INCRBY', KEYS[1], ARGV[1])
  if tonumber(ARGV[2]) > 0 and redis.call('PTTL', KEYS[1]) == -1 then
    redis.call('EXPIRE', KEYS[1], ARGV[2])
  end
  return n
end
if tonumber(ARGV[2]) > 0 then
  redis.call('SET', KEYS[1], ARGV[1], 'EX', ARGV[2])
else
  redis.call('SET', KEYS[1], ARGV[1])
end
return tonumber(ARGV[1])
`)

// decrScript: memcache DECR semantics: missing key -> 0 (no create), never below 0, TTL kept.
var decrScript = redis.NewScript(`
local cur = redis.call('GET', KEYS[1])
if not cur then return 0 end
local n = tonumber(cur)
if not n then return 0 end
n = n - tonumber(ARGV[1])
if n < 0 then n = 0 end
local ttl = redis.call('PTTL', KEYS[1])
if ttl > 0 then
  redis.call('SET', KEYS[1], n, 'PX', ttl)
else
  redis.call('SET', KEYS[1], n)
end
return n
`)

func normalizeMode(m string) string {
	switch strings.ToLower(strings.TrimSpace(m)) {
	case BackendDual:
		return BackendDual
	case BackendRedisRead:
		return BackendRedisRead
	case BackendRedis:
		return BackendRedis
	}
	return BackendMemcache
}

// redisTimeout: env CACHE_REDIS_TIMEOUT_MS wins, else the instance timeout (memcache default 20ms).
func redisTimeout(def time.Duration) time.Duration {
	if v := strings.TrimSpace(os.Getenv("CACHE_REDIS_TIMEOUT_MS")); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			return time.Duration(n) * time.Millisecond
		}
	}
	if def <= 0 {
		def = 20 * time.Millisecond
	}
	return def
}

// newRedisBackend builds a plain (non-Sentinel) Redis client for cache use. Config fields win, else env:
//
//	CACHE_REDIS_URL (redis://:pass@host:6379[/db])  or  CACHE_REDIS_ADDR + CACHE_REDIS_PASSWORD
//	CACHE_REDIS_DB (default DB; Config.RedisDB per instance wins), CACHE_REDIS_TIMEOUT_MS (default 20)
//
// Returns nil if nothing usable is configured.
func newRedisBackend(opts *Config, timeout time.Duration) *redis.Client {
	pick := func(a, envName string) string {
		if a != "" {
			return a
		}
		return os.Getenv(envName)
	}
	url := pick(opts.RedisURL, "CACHE_REDIS_URL")
	password := pick(opts.RedisPassword, "CACHE_REDIS_PASSWORD")
	addr := ""
	db := 0
	if url != "" {
		u, err := redis.ParseURL(url)
		if err != nil {
			log.Printf("cache: bad CACHE_REDIS_URL: %v", err)
			return nil
		}
		addr, db = u.Addr, u.DB
		if password == "" {
			password = u.Password
		}
	} else {
		addr = pick(opts.RedisAddr, "CACHE_REDIS_ADDR")
	}
	if addr == "" {
		return nil
	}
	if opts.RedisDB != nil {
		db = *opts.RedisDB
	} else if v := strings.TrimSpace(os.Getenv("CACHE_REDIS_DB")); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n >= 0 {
			db = n
		}
	}
	return redis.NewClient(&redis.Options{
		Addr:         addr,
		Password:     password,
		DB:           db,
		MaxRetries:   -1,
		DialTimeout:  timeout,
		ReadTimeout:  timeout,
		WriteTimeout: timeout,
		PoolTimeout:  timeout,
		PoolSize:     64,
	})
}

// BackendStats are cumulative counters of one backend.
type BackendStats struct{ Hits, Misses, Errors, Timeouts uint64 }

type counters struct{ hits, misses, errs, timeouts atomic.Uint64 }

func (c *counters) snap() BackendStats {
	return BackendStats{c.hits.Load(), c.misses.Load(), c.errs.Load(), c.timeouts.Load()}
}

// err records an error (miss errors excluded by caller). Timeouts are counted as timeouts AND errors.
func (c *counters) err(e error) {
	c.errs.Add(1)
	var ne net.Error
	if errors.Is(e, context.DeadlineExceeded) || (errors.As(e, &ne) && ne.Timeout()) {
		c.timeouts.Add(1)
	}
}

// Stats returns counters per backend ("memcache", "redis") for dev tests/monitoring.
func (cc *MultiClient) Stats() map[string]BackendStats {
	return map[string]BackendStats{"memcache": cc.mcStats.snap(), "redis": cc.rStats.snap()}
}

// Mode returns the active backend mode.
func (cc *MultiClient) Mode() string { return cc.mode }

// GetRedisClient returns the Redis client (nil in memcache mode).
func (cc *MultiClient) GetRedisClient() *redis.Client { return cc.rc }

func (cc *MultiClient) useMC() bool    { return cc.mode != BackendRedis }
func (cc *MultiClient) useRedis() bool { return cc.rc != nil && cc.mode != BackendMemcache }

func okSize(k string, v []byte) bool {
	return len(k) <= maxKeyLen && len(v) <= maxValueSize
}

func (cc *MultiClient) rctx() (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), cc.timeout)
}

// rSet writes to Redis (best effort, error = ignored like memcache Set).
func (cc *MultiClient) rSet(k string, v []byte, secs int32) {
	if !cc.useRedis() || !okSize(k, v) {
		return
	}
	ctx, cancel := cc.rctx()
	defer cancel()
	if secs <= 0 {
		secs = cc.expiration // never store a key without TTL
	}
	if secs <= 0 {
		secs = 360
	}
	if err := cc.rc.Set(ctx, k, v, time.Duration(secs)*time.Second).Err(); err != nil {
		cc.rStats.err(err)
	}
}

// rGet reads from Redis; any error = miss.
func (cc *MultiClient) rGet(k string) ([]byte, bool) {
	if len(k) > maxKeyLen {
		return nil, false
	}
	ctx, cancel := cc.rctx()
	defer cancel()
	b, err := cc.rc.Get(ctx, k).Bytes()
	if err != nil {
		if errors.Is(err, redis.Nil) {
			cc.rStats.misses.Add(1)
		} else {
			cc.rStats.err(err)
		}
		return nil, false
	}
	cc.rStats.hits.Add(1)
	return b, true
}

// getRaw returns the stored bytes per mode: memcache|dual -> memcache; redis-read -> redis then memcache; redis -> redis.
func (cc *MultiClient) getRaw(k string) ([]byte, bool) {
	if cc.mode == BackendRedisRead || cc.mode == BackendRedis {
		if cc.rc != nil {
			if b, ok := cc.rGet(k); ok {
				return b, true
			}
		}
		if cc.mode == BackendRedis {
			return nil, false
		}
	}
	item, err := cc.mc.Get(k)
	if err != nil {
		if errors.Is(err, memcache.ErrCacheMiss) {
			cc.mcStats.misses.Add(1)
		} else {
			cc.mcStats.err(err)
		}
		return nil, false
	}
	cc.mcStats.hits.Add(1)
	return item.Value, true
}

func (cc *MultiClient) rIncr(k string, val uint64) (uint64, bool) {
	ctx, cancel := cc.rctx()
	defer cancel()
	n, err := incrScript.Run(ctx, cc.rc, []string{k}, strconv.FormatUint(val, 10), cc.expiration).Int64()
	if err != nil || n < 0 {
		if err != nil {
			cc.rStats.err(err)
		}
		return 0, false
	}
	return uint64(n), true
}

func (cc *MultiClient) rDecr(k string, val uint64) (uint64, bool) {
	ctx, cancel := cc.rctx()
	defer cancel()
	n, err := decrScript.Run(ctx, cc.rc, []string{k}, strconv.FormatUint(val, 10)).Int64()
	if err != nil {
		cc.rStats.err(err)
	}
	if err != nil || n < 0 {
		return 0, false
	}
	return uint64(n), true
}
