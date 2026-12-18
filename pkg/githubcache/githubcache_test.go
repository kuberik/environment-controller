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

package githubcache

import (
	"bytes"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cjwagner/httpcache"
)

func TestLRUEvictsLeastRecentlyUsed(t *testing.T) {
	l := NewLRU(10)
	l.Set("a", []byte("1234"))
	l.Set("b", []byte("1234"))
	if _, ok := l.Get("a"); !ok { // a is now the most recent
		t.Fatal("a missing")
	}
	l.Set("c", []byte("1234")) // 12 bytes > 10: b goes
	if _, ok := l.Get("b"); ok {
		t.Fatal("b should have been evicted")
	}
	if _, ok := l.Get("a"); !ok {
		t.Fatal("a should have stayed")
	}
	l.Set("big", make([]byte, 11)) // larger than the whole cache: not stored
	if _, ok := l.Get("big"); ok {
		t.Fatal("an entry larger than the cache must not be stored")
	}
	l.Delete("a")
	if _, ok := l.Get("a"); ok {
		t.Fatal("a should be deleted")
	}
}

func TestDropAuthVary(t *testing.T) {
	rt := DropAuthVary(roundTripFunc(func(r *http.Request) (*http.Response, error) {
		h := http.Header{}
		h.Add("Vary", "Accept, Authorization, Cookie, X-GitHub-OTP")
		h.Add("Vary", "Accept-Encoding")
		return &http.Response{StatusCode: 200, Header: h, Body: io.NopCloser(strings.NewReader(""))}, nil
	}))
	resp, err := rt.RoundTrip(httptest.NewRequest("GET", "https://api.github.com/x", nil))
	if err != nil {
		t.Fatal(err)
	}
	if got := resp.Header.Get("Vary"); got != "Accept, X-GitHub-OTP, Accept-Encoding" {
		t.Fatalf("Vary = %q", got)
	}
}

// The token must never reach the store: with DropAuthVary under httpcache, the
// stored entry carries no X-Varied-Authorization, and a repeat is still served
// from the cache (revalidated with the ETag, answered 304).
func TestTokenIsNotStoredAndRepeatRevalidates(t *testing.T) {
	var full, notModified atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("ETag", `"v1"`)
		w.Header().Set("Vary", "Accept, Authorization, Cookie")
		w.Header().Set("Cache-Control", "no-cache")
		if r.Header.Get("If-None-Match") == `"v1"` {
			notModified.Add(1)
			w.WriteHeader(http.StatusNotModified)
			return
		}
		full.Add(1)
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer srv.Close()

	store, err := New(Config{Backend: BackendMemory})
	if err != nil {
		t.Fatal(err)
	}
	cache := store.Partition(PartitionKey("Bearer secret-token"))
	tr := httpcache.NewTransport(cache)
	tr.Transport = DropAuthVary(http.DefaultTransport)
	client := &http.Client{Transport: tr}
	for i := 0; i < 2; i++ {
		req, _ := http.NewRequest("GET", srv.URL+"/repos/o/r", nil)
		req.Header.Set("Authorization", "Bearer secret-token")
		resp, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		body, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if string(body) != `{"ok":true}` {
			t.Fatalf("body %q", body)
		}
	}
	if full.Load() != 1 || notModified.Load() != 1 {
		t.Fatalf("want 1 full + 1 conditional request, got %d + %d", full.Load(), notModified.Load())
	}
	stored, ok := cache.Get(srv.URL + "/repos/o/r")
	if !ok {
		t.Fatal("nothing stored")
	}
	if bytes.Contains(stored, []byte("secret-token")) {
		t.Fatalf("the token was stored:\n%s", stored)
	}
}

func TestEtagOf(t *testing.T) {
	b := []byte("HTTP/1.1 200 OK\r\nEtag: \"abc\"\r\nContent-Length: 2\r\n\r\n{}")
	if got := etagOf(b); got != `"abc"` {
		t.Fatalf("etag %q", got)
	}
	if etagOf(nil) != "" || etagOf([]byte("garbage")) != "" {
		t.Fatal("no etag expected")
	}
}

func TestUnknownBackend(t *testing.T) {
	if _, err := New(Config{Backend: "disk"}); err == nil {
		t.Fatal("want an error")
	}
	if _, err := New(Config{Backend: BackendValkey}); err == nil {
		t.Fatal("valkey without an address must fail")
	}
}

// Needs a Valkey: VALKEY_ADDR=127.0.0.1:6379 go test ./pkg/githubcache/
func TestValkeySurvivesRestartAndSharesAcrossProcesses(t *testing.T) {
	addr := os.Getenv("VALKEY_ADDR")
	if addr == "" {
		t.Skip("VALKEY_ADDR not set")
	}
	prefix := fmt.Sprintf("test:%d", time.Now().UnixNano())
	mk := func() httpcache.Cache {
		s, err := New(Config{Backend: BackendValkey, ValkeyAddrs: []string{addr}, KeyPrefix: prefix, TTL: time.Minute})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(s.Close)
		return s.Partition("p1")
	}
	resp := func(etag, body string) []byte {
		return []byte(fmt.Sprintf("HTTP/1.1 200 OK\r\nEtag: %s\r\nContent-Length: %d\r\n\r\n%s", etag, len(body), body))
	}
	a := mk()
	a.Set("u", resp(`"v1"`, "one"))

	b := mk() // a fresh process (a restart): empty memory, same Valkey
	got, ok := b.Get("u")
	if !ok || !bytes.HasSuffix(got, []byte("one")) {
		t.Fatalf("restarted process should read Valkey's copy, got %q %v", got, ok)
	}

	a.Set("u", resp(`"v2"`, "two")) // another process sees a change
	got, ok = b.Get("u")            // b's local copy is v1; Valkey's ETag differs, so b takes v2
	if !ok || !bytes.HasSuffix(got, []byte("two")) {
		t.Fatalf("want Valkey's newer copy, got %q", got)
	}

	other := func() httpcache.Cache {
		s, _ := New(Config{Backend: BackendValkey, ValkeyAddrs: []string{addr}, KeyPrefix: prefix})
		t.Cleanup(s.Close)
		return s.Partition("p2")
	}()
	if _, ok := other.Get("u"); ok {
		t.Fatal("another partition (another token) must not see the entry")
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }
