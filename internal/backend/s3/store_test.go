package s3

import (
	"context"
	"encoding/json"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/go-github/v62/github"
)

func newTestStore(t *testing.T) (*Store, *MemoryObjects) {
	t.Helper()
	m := NewMemoryObjects()
	return NewStore(m, "bucket", "environments"), m
}

func create(t *testing.T, s *Store, task, env, ref string, payload any) *github.Deployment {
	t.Helper()
	raw, _ := json.Marshal(payload)
	d, _, err := s.CreateDeployment(context.Background(), "team", "app", &github.DeploymentRequest{
		Ref: github.String(ref), Task: github.String(task), Environment: github.String(env), Payload: json.RawMessage(raw),
	})
	if err != nil {
		t.Fatal(err)
	}
	return d
}

func TestCreateListAndFilter(t *testing.T) {
	ctx := context.Background()
	s, m := newTestStore(t)
	a := create(t, s, "deploy:kuberik/app", "kuberik/app/dev", "sha1", map[string]string{"id": "1"})
	b := create(t, s, "deploy:kuberik/app", "kuberik/app/prod", "sha1", map[string]string{"id": "1"})
	c := create(t, s, "deploy:kuberik/app", "kuberik/app/dev", "sha2", map[string]string{"id": "2"})
	create(t, s, "deploy:kuberik/other", "kuberik/other/dev", "sha1", nil)

	keys := m.Keys()
	if len(keys) != 4 {
		t.Fatalf("keys: %v", keys)
	}
	if !strings.HasPrefix(keys[0], "environments/team/app/deploy:kuberik%2Fapp/kuberik%2Fapp%2Fdev/") {
		t.Fatalf("unexpected key layout %q", keys[0])
	}

	all, _, err := s.ListDeployments(ctx, "team", "app", &github.DeploymentsListOptions{Task: "deploy:kuberik/app"})
	if err != nil {
		t.Fatal(err)
	}
	if len(all) != 3 || all[0].GetID() != c.GetID() || all[1].GetID() != b.GetID() || all[2].GetID() != a.GetID() {
		t.Fatalf("want newest first c,b,a; got %v", ids(all))
	}
	dev, _, _ := s.ListDeployments(ctx, "team", "app", &github.DeploymentsListOptions{Task: "deploy:kuberik/app", Environment: "kuberik/app/dev"})
	if len(dev) != 2 {
		t.Fatalf("dev: %v", ids(dev))
	}
	byRef, _, _ := s.ListDeployments(ctx, "team", "app", &github.DeploymentsListOptions{Task: "deploy:kuberik/app", Environment: "kuberik/app/dev", Ref: "sha1"})
	if len(byRef) != 1 || byRef[0].GetID() != a.GetID() {
		t.Fatalf("ref filter: %v", ids(byRef))
	}
	if string(byRef[0].Payload) != `{"id":"1"}` {
		t.Fatalf("payload %s", byRef[0].Payload)
	}

	// Within ListTTL, lists of any environment of the task and status reads
	// make no requests at all.
	lists, gets := m.CallCount("ListObjectsV2"), m.CallCount("GetObject")
	_, _, _ = s.ListDeployments(ctx, "team", "app", &github.DeploymentsListOptions{Task: "deploy:kuberik/app", Environment: "kuberik/app/prod"})
	_, _, _ = s.ListDeploymentStatuses(ctx, "team", "app", a.GetID(), nil)
	if m.CallCount("ListObjectsV2") != lists || m.CallCount("GetObject") != gets {
		t.Fatalf("fresh listing not reused: lists %d->%d gets %d->%d", lists, m.CallCount("ListObjectsV2"), gets, m.CallCount("GetObject"))
	}

	// After the TTL one LIST, and no GET for unchanged objects.
	s.ListTTL = 0
	_, _, _ = s.ListDeployments(ctx, "team", "app", &github.DeploymentsListOptions{Task: "deploy:kuberik/app"})
	if m.CallCount("ListObjectsV2") != lists+1 || m.CallCount("GetObject") != gets {
		t.Fatalf("unchanged objects were fetched again")
	}
}

func TestOtherWriterSeenAfterTTL(t *testing.T) {
	ctx := context.Background()
	s, m := newTestStore(t)
	other := NewStore(m, "bucket", "environments")
	opts := &github.DeploymentsListOptions{Task: "deploy:x"}
	if got, _, _ := s.ListDeployments(ctx, "team", "app", opts); len(got) != 0 {
		t.Fatal("not empty")
	}
	d := create(t, other, "deploy:x", "x/dev", "r", nil)
	s.ListTTL = 0
	got, _, _ := s.ListDeployments(ctx, "team", "app", opts)
	if len(got) != 1 {
		t.Fatalf("other writer's deployment not seen")
	}
	// A status written elsewhere is appended without losing it, even though
	// this Store's cached copy is stale.
	s.ListTTL = time.Hour
	_, _, _ = other.CreateDeploymentStatus(ctx, "team", "app", d.GetID(), &github.DeploymentStatusRequest{State: github.String("pending")})
	_, _, err := s.CreateDeploymentStatus(ctx, "team", "app", d.GetID(), &github.DeploymentStatusRequest{State: github.String("success")})
	if err != nil {
		t.Fatal(err)
	}
	st, _, _ := other.ListDeploymentStatuses(ctx, "team", "app", d.GetID(), nil)
	if len(st) != 2 {
		t.Fatalf("statuses: %d", len(st))
	}
}

func TestPagination(t *testing.T) {
	ctx := context.Background()
	s, m := newTestStore(t)
	m.PageSize = 2
	for i := 0; i < 5; i++ {
		create(t, s, "deploy:x", "x/dev", "r", nil)
	}
	p1, r1, _ := s.ListDeployments(ctx, "team", "app", &github.DeploymentsListOptions{Task: "deploy:x", ListOptions: github.ListOptions{PerPage: 3}})
	if len(p1) != 3 || r1.NextPage != 2 {
		t.Fatalf("page 1: %d next %d", len(p1), r1.NextPage)
	}
	p2, r2, _ := s.ListDeployments(ctx, "team", "app", &github.DeploymentsListOptions{Task: "deploy:x", ListOptions: github.ListOptions{PerPage: 3, Page: 2}})
	if len(p2) != 2 || r2.NextPage != 0 {
		t.Fatalf("page 2: %d next %d", len(p2), r2.NextPage)
	}
}

func TestStatusesNewestFirstAndConcurrentWriters(t *testing.T) {
	ctx := context.Background()
	s, m := newTestStore(t)
	d := create(t, s, "deploy:x", "x/dev", "r", nil)

	// A second Store (another cluster) sharing the bucket.
	other := NewStore(m, "bucket", "environments")

	var wg sync.WaitGroup
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			st := s
			if i%2 == 1 {
				st = other
			}
			if _, _, err := st.CreateDeploymentStatus(ctx, "team", "app", d.GetID(), &github.DeploymentStatusRequest{
				State: github.String("pending"), Description: github.String("x"),
			}); err != nil {
				t.Error(err)
			}
		}(i)
	}
	wg.Wait()
	_, _, _ = s.CreateDeploymentStatus(ctx, "team", "app", d.GetID(), &github.DeploymentStatusRequest{State: github.String("success")})

	statuses, _, err := other.ListDeploymentStatuses(ctx, "team", "app", d.GetID(), &github.ListOptions{PerPage: 100})
	if err != nil {
		t.Fatal(err)
	}
	if len(statuses) != 11 {
		t.Fatalf("lost updates: %d statuses", len(statuses))
	}
	if statuses[0].GetState() != "success" {
		t.Fatalf("newest first: %s", statuses[0].GetState())
	}
	if statuses[0].GetEnvironment() != "x/dev" {
		t.Fatalf("status environment defaults to the deployment's: %q", statuses[0].GetEnvironment())
	}

	got, _, err := other.GetDeployment(ctx, "team", "app", d.GetID())
	if err != nil || got.GetRef() != "r" {
		t.Fatalf("get: %v %v", got, err)
	}
	if _, _, err := other.GetDeployment(ctx, "team", "app", 42); err == nil {
		t.Fatal("want not found")
	}
}

func TestParseKeyAndValidation(t *testing.T) {
	ctx := context.Background()
	s, m := newTestStore(t)
	d := create(t, s, "deploy:kuberik/app", "kuberik/app/prod", "r", nil)
	owner, repo, task, env, id, ok := ParseKey("environments", m.Keys()[0])
	if !ok || owner != "team" || repo != "app" || task != "deploy:kuberik/app" || env != "kuberik/app/prod" || id != d.GetID() {
		t.Fatalf("parse: %v %v %v %v %v %v", owner, repo, task, env, id, ok)
	}
	if _, _, _, _, _, ok := ParseKey("environments", "other/team/app/x/y/1.json"); ok {
		t.Fatal("foreign prefix parsed")
	}
	if _, _, err := s.ListDeployments(ctx, "..", "app", nil); err == nil {
		t.Fatal("want invalid owner")
	}
}

func ids(ds []*github.Deployment) []int64 {
	out := make([]int64, 0, len(ds))
	for _, d := range ds {
		out = append(out, d.GetID())
	}
	return out
}

func TestInvalidateDropsStaleListing(t *testing.T) {
	ctx := context.Background()
	s, m := newTestStore(t)
	other := NewStore(m, "bucket", "environments")
	s.ListTTL = time.Hour
	d := create(t, s, "deploy:x", "x/dev", "r", nil)
	statuses := func() int {
		deps, _, err := s.ListDeployments(ctx, "team", "app", &github.DeploymentsListOptions{Task: "deploy:x"})
		if err != nil || len(deps) != 1 {
			t.Fatalf("list: %v %d", err, len(deps))
		}
		st, _, err := s.ListDeploymentStatuses(ctx, "team", "app", deps[0].GetID(), nil)
		if err != nil {
			t.Fatal(err)
		}
		return len(st)
	}
	if n := statuses(); n != 0 {
		t.Fatalf("statuses: %d", n)
	}
	if _, _, err := other.CreateDeploymentStatus(ctx, "team", "app", d.GetID(), &github.DeploymentStatusRequest{State: github.String("success")}); err != nil {
		t.Fatal(err)
	}
	if n := statuses(); n != 0 {
		t.Fatalf("within ListTTL the cached listing is reused, got %d statuses", n)
	}
	key := s.objectKey("team", "app", "deploy:x", "x/dev", d.GetID())
	s.Invalidate("another-bucket", key)
	if n := statuses(); n != 0 {
		t.Fatalf("another bucket's event must not invalidate, got %d statuses", n)
	}
	s.Invalidate("bucket", key)
	if n := statuses(); n != 1 {
		t.Fatalf("after an event the change is read, got %d statuses", n)
	}
}
