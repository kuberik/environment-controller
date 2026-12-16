/*
Copyright 2026 The Kuberik Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

// Package githubcache is the store behind the GitHub HTTP caches of the
// environment controller and the rollout dashboard.
//
// Both put an httpcache transport (github.com/cjwagner/httpcache, directly or
// through prow's ghcache) in front of GitHub, one cache partition per hashed
// Authorization header, and both rewrite GitHub's Cache-Control so every
// stored answer is revalidated with a conditional request. A 304 does not
// count against GitHub's rate limit, so a warm cache turns repeat reads into
// free requests, and a stale entry can never be served as fresh.
//
// This package gives those partitions a store:
//
//   - memory: a bounded LRU per partition. Lost when the process restarts.
//   - valkey: the same LRU in front of a shared Valkey (or Redis) server, so
//     the cache survives restarts and upgrades and is shared by every process
//     that points at the same server. Two keys per entry: the response body
//     and its ETag. Get reads the small ETag key first and fetches the body
//     only when it differs from the local copy; Set writes only when the ETag
//     changed. Valkey is an optimisation: an error falls back to the local
//     copy and never fails a request.
//
// The token is never stored. httpcache records each request header a response
// varies on as X-Varied-<Header>, and GitHub varies on Authorization, so a
// stored entry would carry "Bearer <token>" in plain text. DropAuthVary removes
// Authorization (and Cookie) from Vary before httpcache sees the response; the
// partition, keyed by a SHA-256 of the header, already keeps identities apart.
package githubcache

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/cjwagner/httpcache"
	"github.com/valkey-io/valkey-go"
)

// Backend names, as accepted on the command line (--github-cache).
const (
	BackendMemory = "memory"
	BackendValkey = "valkey"
)

// Config selects and configures the store.
type Config struct {
	// Backend is BackendMemory (default) or BackendValkey.
	Backend string
	// MemoryMaxBytes bounds each partition's in-memory LRU. Default 32 MiB.
	MemoryMaxBytes int
	// ValkeyAddrs are host:port addresses of the Valkey server or cluster.
	ValkeyAddrs []string
	// ValkeyUsername and ValkeyPassword authenticate to Valkey (both optional).
	ValkeyUsername string
	ValkeyPassword string
	// ValkeyTLS connects with TLS (system roots).
	ValkeyTLS bool
	// TTL is how long Valkey keeps an entry nobody rewrote. Default 24h.
	TTL time.Duration
	// KeyPrefix namespaces this component's keys, e.g. "kuberik:dashboard".
	// Components that may share entries (same token, same URLs) can use the
	// same prefix.
	KeyPrefix string
	// OnError, when set, is told about Valkey errors (the request goes on
	// with the local copy). Called at most once per 10 seconds.
	OnError func(error)
}

const (
	defaultMemoryMaxBytes = 32 << 20
	defaultTTL            = 24 * time.Hour
	valkeyTimeout         = 250 * time.Millisecond
)

// Store makes one httpcache.Cache per partition.
type Store struct {
	cfg    Config
	client valkey.Client

	errMu   sync.Mutex
	lastErr time.Time
}

// New builds the store. With the valkey backend it connects (and fails if the
// server cannot be reached at start, so a misconfiguration is visible).
func New(cfg Config) (*Store, error) {
	if cfg.MemoryMaxBytes <= 0 {
		cfg.MemoryMaxBytes = defaultMemoryMaxBytes
	}
	if cfg.TTL <= 0 {
		cfg.TTL = defaultTTL
	}
	if cfg.KeyPrefix == "" {
		cfg.KeyPrefix = "kuberik:github"
	}
	s := &Store{cfg: cfg}
	switch cfg.Backend {
	case "", BackendMemory:
		s.cfg.Backend = BackendMemory
	case BackendValkey:
		if len(cfg.ValkeyAddrs) == 0 {
			return nil, errors.New("githubcache: valkey backend needs at least one address")
		}
		opt := valkey.ClientOption{
			InitAddress:  cfg.ValkeyAddrs,
			Username:     cfg.ValkeyUsername,
			Password:     cfg.ValkeyPassword,
			DisableCache: true, // server-assisted client caching is not needed: the LRU in front is ours
		}
		if cfg.ValkeyTLS {
			opt.TLSConfig = &tls.Config{MinVersion: tls.VersionTLS12}
		}
		c, err := valkey.NewClient(opt)
		if err != nil {
			return nil, fmt.Errorf("githubcache: connect to valkey %v: %w", cfg.ValkeyAddrs, err)
		}
		s.client = c
	default:
		return nil, fmt.Errorf("githubcache: unknown backend %q (want %q or %q)", cfg.Backend, BackendMemory, BackendValkey)
	}
	return s, nil
}

// Backend reports the backend in use.
func (s *Store) Backend() string { return s.cfg.Backend }

// Close releases the Valkey connection.
func (s *Store) Close() {
	if s.client != nil {
		s.client.Close()
	}
}

// Partition returns the cache for one partition key (a hash of the
// Authorization header; never the raw header).
func (s *Store) Partition(partitionKey string) httpcache.Cache {
	local := NewLRU(s.cfg.MemoryMaxBytes)
	if s.client == nil {
		return local
	}
	return &tiered{store: s, local: local, ns: s.cfg.KeyPrefix + ":" + partitionKey, synced: map[string]string{}}
}

// PartitionKey hashes an Authorization header into a partition key, the same
// way prow's ghcache does, so the raw token never appears in a key.
func PartitionKey(authorization string) string {
	sum := sha256.Sum256([]byte(authorization))
	return hex.EncodeToString(sum[:])
}

func (s *Store) reportError(err error) {
	if s.cfg.OnError == nil || err == nil {
		return
	}
	s.errMu.Lock()
	defer s.errMu.Unlock()
	if time.Since(s.lastErr) < 10*time.Second {
		return
	}
	s.lastErr = time.Now()
	s.cfg.OnError(err)
}

// ── memory ─────────────────────────────────────────────────────────────────

type lruEntry struct {
	key  string
	body []byte
	prev *lruEntry
	next *lruEntry
}

// LRU is a byte-bounded least-recently-used httpcache.Cache.
type LRU struct {
	mu    sync.Mutex
	max   int
	size  int
	items map[string]*lruEntry
	head  lruEntry // sentinel: head.next is the most recent
}

// NewLRU returns an empty LRU holding at most maxBytes of bodies.
func NewLRU(maxBytes int) *LRU {
	l := &LRU{max: maxBytes, items: map[string]*lruEntry{}}
	l.head.next, l.head.prev = &l.head, &l.head
	return l
}

func (l *LRU) unlink(e *lruEntry) { e.prev.next, e.next.prev = e.next, e.prev }
func (l *LRU) front(e *lruEntry) {
	e.next, e.prev = l.head.next, &l.head
	l.head.next.prev = e
	l.head.next = e
}

// Get implements httpcache.Cache.
func (l *LRU) Get(key string) ([]byte, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	e, ok := l.items[key]
	if !ok {
		return nil, false
	}
	l.unlink(e)
	l.front(e)
	return e.body, true
}

// Set implements httpcache.Cache.
func (l *LRU) Set(key string, body []byte) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if len(body) > l.max {
		return
	}
	if e, ok := l.items[key]; ok {
		l.size += len(body) - len(e.body)
		e.body = body
		l.unlink(e)
		l.front(e)
	} else {
		e := &lruEntry{key: key, body: body}
		l.items[key] = e
		l.front(e)
		l.size += len(body)
	}
	for l.size > l.max {
		victim := l.head.prev
		l.unlink(victim)
		delete(l.items, victim.key)
		l.size -= len(victim.body)
	}
}

// Delete implements httpcache.Cache.
func (l *LRU) Delete(key string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if e, ok := l.items[key]; ok {
		l.unlink(e)
		delete(l.items, key)
		l.size -= len(e.body)
	}
}

// ── valkey ─────────────────────────────────────────────────────────────────

// tiered is the local LRU in front of Valkey, kept in step by ETag.
type tiered struct {
	store *Store
	local *LRU
	ns    string

	mu     sync.Mutex
	synced map[string]string // key -> ETag last written to (or read from) Valkey by this process
}

func (t *tiered) keys(key string) (body, etag string) {
	sum := sha256.Sum256([]byte(key))
	k := t.ns + ":" + hex.EncodeToString(sum[:16])
	return k + ":b", k + ":e"
}

func (t *tiered) ctx() (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), valkeyTimeout)
}

func (t *tiered) remember(key, etag string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if len(t.synced) > 50_000 {
		t.synced = map[string]string{}
	}
	t.synced[key] = etag
}

// Get implements httpcache.Cache: the local copy when Valkey holds the same
// ETag (one small round trip), else Valkey's copy, else the local one.
func (t *tiered) Get(key string) ([]byte, bool) {
	local, ok := t.local.Get(key)
	bk, ek := t.keys(key)
	c := t.store.client
	ctx, cancel := t.ctx()
	defer cancel()
	remote, err := c.Do(ctx, c.B().Get().Key(ek).Build()).ToString()
	if err != nil {
		if !valkey.IsValkeyNil(err) {
			t.store.reportError(err)
		}
		return local, ok
	}
	if ok && etagOf(local) == remote {
		return local, true
	}
	body, err := c.Do(ctx, c.B().Get().Key(bk).Build()).AsBytes()
	if err != nil {
		if !valkey.IsValkeyNil(err) {
			t.store.reportError(err)
		}
		return local, ok
	}
	t.local.Set(key, body)
	t.remember(key, remote)
	return body, true
}

// Set implements httpcache.Cache: always local; Valkey only when the ETag
// changed (a revalidated 304 rewrites the same body and costs nothing).
func (t *tiered) Set(key string, body []byte) {
	t.local.Set(key, body)
	etag := etagOf(body)
	if etag == "" {
		return
	}
	t.mu.Lock()
	same := t.synced[key] == etag
	t.mu.Unlock()
	if same {
		return
	}
	bk, ek := t.keys(key)
	c := t.store.client
	ttl := t.store.cfg.TTL
	ctx, cancel := t.ctx()
	defer cancel()
	for _, err := range c.DoMulti(ctx,
		c.B().Set().Key(bk).Value(valkey.BinaryString(body)).Ex(ttl).Build(),
		c.B().Set().Key(ek).Value(etag).Ex(ttl).Build(),
	) {
		if err.Error() != nil {
			t.store.reportError(err.Error())
			return
		}
	}
	t.remember(key, etag)
}

// Delete implements httpcache.Cache. Only the local copy: another process's
// copy in Valkey is still a valid starting point for a conditional request.
func (t *tiered) Delete(key string) {
	t.local.Delete(key)
}

// etagOf reads the ETag of a cached response (httpcache stores the full
// response as written by httputil.DumpResponse).
func etagOf(b []byte) string {
	if len(b) == 0 {
		return ""
	}
	resp, err := http.ReadResponse(bufio.NewReader(bytes.NewReader(b)), nil)
	if err != nil {
		return ""
	}
	_ = resp.Body.Close()
	return resp.Header.Get("ETag")
}

// ── transport ──────────────────────────────────────────────────────────────

// DropAuthVary wraps the transport UNDER an httpcache transport so responses
// no longer vary on Authorization or Cookie. httpcache would otherwise store
// the request's token in every entry (X-Varied-Authorization). Safe only when
// the cache is partitioned by Authorization, which both callers do.
func DropAuthVary(next http.RoundTripper) http.RoundTripper {
	return dropAuthVary{next: next}
}

type dropAuthVary struct{ next http.RoundTripper }

func (d dropAuthVary) RoundTrip(r *http.Request) (*http.Response, error) {
	resp, err := d.next.RoundTrip(r)
	if err != nil || resp == nil {
		return resp, err
	}
	if vs := resp.Header.Values("Vary"); len(vs) > 0 {
		var keep []string
		for _, v := range vs {
			for _, f := range strings.Split(v, ",") {
				f = strings.TrimSpace(f)
				if f == "" || strings.EqualFold(f, "Authorization") || strings.EqualFold(f, "Cookie") {
					continue
				}
				keep = append(keep, f)
			}
		}
		resp.Header.Del("Vary")
		if len(keep) > 0 {
			resp.Header.Set("Vary", strings.Join(keep, ", "))
		}
	}
	return resp, nil
}
