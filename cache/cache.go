package cache

import (
	"encoding/json"
	"fmt"
	"log"
	"os"
	"sync"
	"time"

	"github.com/bradfitz/gomemcache/memcache"
	"github.com/patrickmn/go-cache"
	"github.com/redis/go-redis/v9"
)

var mu sync.Mutex

type Client struct {
	prefix string
	client *cache.Cache
}

type Config struct {
	Prefix    string
	MCServer  string
	CacheTime int
	MaxConns  int
	Timeout   time.Duration

	// Backend mode: memcache (default) | dual | redis-read | redis. Empty = env CACHE_BACKEND.
	Mode string
	// Redis target (used when mode != memcache). Empty fields fall back to CACHE_REDIS_* env.
	RedisURL      string // redis://:pass@host:port/db (password/DB taken from here)
	RedisDB       *int   // overrides DB in URL/env (cl1 layout: cache-1 -> 3, memcache-2 -> 7, memcache-3 -> 9)
	RedisPassword string
	RedisAddr     string // host:port when no URL
}

type MultiClient struct {
	prefix     string
	expiration int32
	client     *cache.Cache
	mc         *memcache.Client
	rc         *redis.Client // nil in memcache mode
	mode       string
	timeout    time.Duration
	mcStats    counters
	rStats     counters
}

func NewClient(prefix string, defCacheTime int) *Client {
	var cacheTime = time.Duration(defCacheTime) * time.Minute
	c := cache.New(cacheTime, 5*time.Minute)

	var cc = &Client{client: c, prefix: prefix}
	return cc
}

func (cc *Client) getKeyName(key string) string {
	return cc.prefix + "_" + key
}

func (cc *Client) Set(key string, val interface{}) {
	cc.client.SetDefault(cc.getKeyName(key), val)
}

func (cc *Client) SetWithExpire(key string, val interface{}, duration time.Duration) {
	cc.client.Set(cc.getKeyName(key), val, duration)
}

func (cc *Client) Get(key string) (interface{}, bool) {
	return cc.client.Get(cc.getKeyName(key))
}

func (cc *Client) Delete(key string) {
	cc.client.Delete(cc.getKeyName(key))
}

// NewMultiClient method will return a pointer to MultiClient object
func NewMultiClient(prefix, mcServer string, defCacheTime int) *MultiClient {
	var cacheTime = time.Duration(defCacheTime) * time.Minute
	c := cache.New(cacheTime, 5*time.Minute)
	mc := memcache.New(mcServer)
	mc.Timeout = 20 * time.Millisecond
	mc.MaxIdleConns = 1024

	var cc = &MultiClient{client: c, mc: mc, prefix: prefix, expiration: int32(defCacheTime * 36), mode: BackendMemcache, timeout: mc.Timeout}
	cc.initBackend(&Config{})
	return cc
}

// NewMultiClientV2 method will return a pointer to MultiClient object
func NewMultiClientV2(opts *Config) *MultiClient {
	var cacheTime = time.Duration(opts.CacheTime) * time.Minute
	c := cache.New(cacheTime, 5*time.Minute)
	mc := memcache.New(opts.MCServer)
	mc.Timeout = 20 * time.Millisecond
	mc.MaxIdleConns = opts.MaxConns
	if opts.Timeout > 0 {
		mc.Timeout = opts.Timeout
	}

	var cc = &MultiClient{client: c, mc: mc, prefix: opts.Prefix, expiration: int32(opts.CacheTime * 36), mode: BackendMemcache, timeout: mc.Timeout}
	cc.initBackend(opts)
	return cc
}

// initBackend picks the backend mode (Config.Mode, else env CACHE_BACKEND). Without a usable
// Redis target it logs and falls back to memcache, so nothing changes unless explicitly configured.
func (cc *MultiClient) initBackend(opts *Config) {
	mode := opts.Mode
	if mode == "" {
		mode = os.Getenv("CACHE_BACKEND")
	}
	mode = normalizeMode(mode)
	if mode == BackendMemcache {
		return
	}
	cc.timeout = redisTimeout(cc.timeout)
	rc := newRedisBackend(opts, cc.timeout)
	if rc == nil {
		log.Printf("cache: CACHE_BACKEND=%s but no Redis target configured, falling back to memcache", mode)
		return
	}
	cc.rc, cc.mode = rc, mode
}

// GetInternalClient method will return the pointer to internal memory cache client
func (cc *MultiClient) GetInternalClient() *cache.Cache {
	return cc.client
}

func (cc *MultiClient) GetMemcacheClient() *memcache.Client {
	return cc.mc
}

func (cc *MultiClient) getKeyName(key string) string {
	return cc.prefix + "_" + key
}

// Set method will set the object in both memory cache and memcache
func (cc *MultiClient) Set(key string, val interface{}) {
	k := cc.getKeyName(key)
	cc.client.SetDefault(k, val)

	result, err := json.Marshal(val)
	if err == nil {
		if cc.useMC() {
			cc.mc.Set(&memcache.Item{
				Key:        k,
				Value:      result,
				Expiration: cc.expiration,
			})
		}
		cc.rSet(k, result, cc.expiration)
	}
}

// SetInMemory method will set the object in memory cache
func (cc *MultiClient) SetInMemory(key string, val interface{}) {
	k := cc.getKeyName(key)
	cc.client.Set(k, val, time.Duration(cc.expiration)*time.Second)
}

// DelFromMemory method will delete the object from memory
func (cc *MultiClient) DelFromMemory(key string) {
	k := cc.getKeyName(key)
	cc.client.Delete(k)
}

// SetWithExpire method will set the object in both memory cache and memcache
func (cc *MultiClient) SetWithExpire(key string, val interface{}, secs int) {
	k := cc.getKeyName(key)
	cc.client.Set(k, val, time.Duration(secs)*time.Second)

	result, err := json.Marshal(val)
	if err == nil {
		if cc.useMC() {
			cc.mc.Set(&memcache.Item{
				Key:        k,
				Value:      result,
				Expiration: int32(secs),
			})
		}
		cc.rSet(k, result, int32(secs))
	}
}

// Get method tires to find the key from memory cache then check memcache
func (cc *MultiClient) Get(key string) (interface{}, bool) {
	k := cc.getKeyName(key)
	result, found := cc.client.Get(k)
	if found {
		return result, found
	}
	val, ok := cc.getRaw(k)
	if ok {
		var cacheObj interface{}
		err := json.Unmarshal(val, cacheObj)
		if err == nil {
			return cacheObj, true
		}
	}

	return nil, false
}

// GetWithSet method tries to get the key from program memory cache and if
// it fails then tries memcache and if the item is found in memcache then it
// is set in program memory for faster lookup
func (cc *MultiClient) GetWithSet(key string, resultObj interface{}) (interface{}, bool) {
	k := cc.getKeyName(key)
	result, found := cc.client.Get(k)
	if found {
		return result, found
	}
	val, ok := cc.getRaw(k)
	if ok {
		mu.Lock()
		err := json.Unmarshal(val, resultObj)
		mu.Unlock()
		if err == nil {
			cc.client.Set(k, resultObj, time.Duration(cc.expiration)*time.Second)
			return resultObj, true
		}
	}

	return nil, false
}

// GetSliceOrBytes method tries to get the key from program memory cache and if
// it fails then tries memcache and if the item is found in memcache then it
// is set in program memory for faster lookup
func (cc *MultiClient) GetSliceOrBytes(key string) (interface{}, bool) {
	k := cc.getKeyName(key)
	result, found := cc.client.Get(k)
	if found {
		return result, found
	}
	if val, ok := cc.getRaw(k); ok {
		return val, true
	}

	return nil, false
}

// GetIntWithSet method tries to get the key from program memory cache and if
// it fails then tries memcache and if the item is found in memcache then it
// is set in program memory for faster lookup
func (cc *MultiClient) GetIntWithSet(key string, resultObj int64) (int64, bool) {
	k := cc.getKeyName(key)
	result, found := cc.client.Get(k)
	if found {
		r := result.(int64)
		return r, found
	}
	val, ok := cc.getRaw(k)
	if ok {
		mu.Lock()
		err := json.Unmarshal(val, &resultObj)
		mu.Unlock()
		if err == nil {
			cc.client.Set(k, resultObj, 5*time.Minute)
			return resultObj, true
		}
	}

	return 0, false
}

// Delete method will remove the key from both memory cache and memcache
func (cc *MultiClient) Delete(key string) {
	k := cc.getKeyName(key)
	cc.client.Delete(k)
	if cc.useMC() {
		cc.mc.Delete(k)
	}
	if cc.useRedis() {
		ctx, cancel := cc.rctx()
		defer cancel()
		cc.rc.Del(ctx, k)
	}
}

// IncrementKey: existing key -> +val, missing key -> created with val (TTL = default). Returns new value (0 on error).
// Counter source of truth: memcache/dual -> memcache (Redis mirrored in dual); redis-read/redis -> Redis
// (redis-read also keeps memcache counter updated for rollback).
func (cc *MultiClient) IncrementKey(key string, val uint64) uint64 {
	if cc.mc == nil {
		return 0
	}
	k := cc.getKeyName(key)
	var rn uint64
	if cc.useRedis() {
		rn, _ = cc.rIncr(k, val)
		if cc.mode == BackendRedis {
			return rn
		}
	}
	mn := cc.mcIncr(k, val)
	if cc.mode == BackendRedisRead {
		return rn
	}
	return mn
}

func (cc *MultiClient) mcIncr(k string, val uint64) uint64 {
	_, err := cc.mc.Get(k)
	if err == nil {
		newValue, _ := cc.mc.Increment(k, val)
		return newValue
	}
	cc.mc.Set(&memcache.Item{
		Key:        k,
		Value:      []byte(fmt.Sprintf("%d", val)),
		Expiration: cc.expiration,
	})
	return val
}

// DecrementKey: missing key -> 0 (not created), never goes below 0.
func (cc *MultiClient) DecrementKey(key string, val uint64) uint64 {
	if cc.mc == nil {
		return 0
	}
	k := cc.getKeyName(key)
	var rn uint64
	if cc.useRedis() {
		rn, _ = cc.rDecr(k, val)
		if cc.mode == BackendRedis {
			return rn
		}
	}
	var mn uint64
	if _, err := cc.mc.Get(k); err == nil {
		mn, _ = cc.mc.Decrement(k, val)
	}
	if cc.mode == BackendRedisRead {
		return rn
	}
	return mn
}
