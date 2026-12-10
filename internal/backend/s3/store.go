/*
Copyright 2026.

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

// Package s3 stores Environment deployments and their statuses in an S3 bucket.
//
// The Store implements the subset of the GitHub Deployments API the controller
// uses (list, get and create deployments, list and create deployment statuses)
// with the same types, so the reconciler logic is shared by both backends and
// the S3 backend has no API rate limit.
//
// Layout: one JSON object per deployment, holding the deployment and its
// statuses (oldest first):
//
//	<prefix>/<owner>/<repo>/<task>/<environment>/<id>.json
//
// task and environment are path-escaped (url.PathEscape), so a deployment named
// "kuberik/app" in environment "kuberik/app/prod" lives under
// "deploy:kuberik%2Fapp/kuberik%2Fapp%2Fprod/". Everything about one deployment
// name sits under one task prefix, which lets IAM policies scope a principal to
// a project ("<prefix>/<owner>/<repo>/*") or to a single deployment name.
//
// Deployments are created with If-None-Match: * and statuses are appended with
// If-Match on the object's ETag, so concurrent writers (other clusters) never
// lose an update. Objects are cached by ETag: a list costs one LIST request per
// 1000 deployments plus a GET only for objects that changed.
package s3

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awss3 "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go"
	smithyhttp "github.com/aws/smithy-go/transport/http"
	"github.com/google/go-github/v62/github"
)

// ObjectAPI is the part of the S3 client the Store uses. *s3.Client implements it.
type ObjectAPI interface {
	ListObjectsV2(ctx context.Context, in *awss3.ListObjectsV2Input, optFns ...func(*awss3.Options)) (*awss3.ListObjectsV2Output, error)
	GetObject(ctx context.Context, in *awss3.GetObjectInput, optFns ...func(*awss3.Options)) (*awss3.GetObjectOutput, error)
	PutObject(ctx context.Context, in *awss3.PutObjectInput, optFns ...func(*awss3.Options)) (*awss3.PutObjectOutput, error)
}

const (
	// documentVersion is the schema version written to every object.
	documentVersion = 1
	// defaultPerPage matches GitHub's default page size.
	defaultPerPage = 30
	// maxWriteAttempts bounds retries of conditional writes that lost a race.
	maxWriteAttempts = 12
	// maxCachedObjects bounds the object cache; it is dropped wholesale when full.
	maxCachedObjects = 20000
	objectSuffix     = ".json"
)

// document is the JSON body of one deployment object.
type document struct {
	Version    int                        `json:"version"`
	Deployment *github.Deployment         `json:"deployment"`
	Statuses   []*github.DeploymentStatus `json:"statuses,omitempty"` // oldest first
}

type cachedObject struct {
	etag string
	raw  []byte
}

// Store reads and writes deployments of one bucket with one set of credentials.
// It is safe for concurrent use.
type Store struct {
	api    ObjectAPI
	bucket string
	prefix string
	now    func() time.Time

	// ListTTL is how long a task listing is reused (default 5s). A reconcile
	// lists every alias of several tiers and then reads the statuses of many
	// deployments; within the TTL all of that is served by one LIST request
	// plus GETs of the objects whose ETag changed. Writes of this Store update
	// the listing, so they are read back at once; writes of other clusters
	// are seen at the latest after ListTTL.
	ListTTL time.Duration

	mu       sync.Mutex
	cache    map[string]cachedObject // object key -> last seen body
	ids      map[int64]string        // deployment ID -> object key
	listings map[string]*listing     // task prefix -> last listing
	lastID   int64
}

type listing struct {
	at    time.Time
	etags map[string]string // object key -> ETag
}

// NewStore returns a Store for bucket. prefix is prepended to every key
// ("" for none, no leading or trailing slash needed).
func NewStore(api ObjectAPI, bucket, prefix string) *Store {
	return &Store{
		api:      api,
		bucket:   bucket,
		prefix:   strings.Trim(prefix, "/"),
		now:      time.Now,
		cache:    map[string]cachedObject{},
		ids:      map[int64]string{},
		listings: map[string]*listing{},
		ListTTL:  5 * time.Second,
	}
}

// ProjectPrefix is the key prefix (with trailing slash) of every object of a project.
func ProjectPrefix(prefix, owner, repo string) string {
	p := strings.Trim(prefix, "/")
	if p != "" {
		p += "/"
	}
	return p + owner + "/" + repo + "/"
}

// TaskPrefix is the key prefix (with trailing slash) of every object of one deployment task.
func TaskPrefix(prefix, owner, repo, task string) string {
	return ProjectPrefix(prefix, owner, repo) + url.PathEscape(task) + "/"
}

// ParseKey splits an object key written by a Store with the given prefix into
// its project, task and environment. ok is false for keys that are not
// deployment objects.
func ParseKey(prefix, key string) (owner, repo, task, environment string, id int64, ok bool) {
	p := strings.Trim(prefix, "/")
	if p != "" {
		if !strings.HasPrefix(key, p+"/") {
			return "", "", "", "", 0, false
		}
		key = strings.TrimPrefix(key, p+"/")
	}
	parts := strings.Split(key, "/")
	if len(parts) != 5 || !strings.HasSuffix(parts[4], objectSuffix) {
		return "", "", "", "", 0, false
	}
	id, err := strconv.ParseInt(strings.TrimSuffix(parts[4], objectSuffix), 10, 64)
	if err != nil {
		return "", "", "", "", 0, false
	}
	task, err1 := url.PathUnescape(parts[2])
	environment, err2 := url.PathUnescape(parts[3])
	if err1 != nil || err2 != nil {
		return "", "", "", "", 0, false
	}
	return parts[0], parts[1], task, environment, id, true
}

func validateSegment(kind, s string) error {
	if s == "" || s == "." || s == ".." || strings.ContainsAny(s, "/\\") {
		return fmt.Errorf("invalid %s %q for the s3 backend", kind, s)
	}
	return nil
}

func (s *Store) objectKey(owner, repo, task, environment string, id int64) string {
	return TaskPrefix(s.prefix, owner, repo, task) + url.PathEscape(environment) + "/" + fmt.Sprintf("%020d", id) + objectSuffix
}

// nextID returns a new, increasing ID: microseconds since the epoch times 1000
// plus random low digits, so IDs from different clusters are ordered by time
// and practically never collide (creation is conditional anyway).
func (s *Store) nextID() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	id := s.now().UnixMicro()*1000 + rand.Int64N(1000)
	if id <= s.lastID {
		id = s.lastID + 1
	}
	s.lastID = id
	return id
}

func okResponse(nextPage int) *github.Response {
	return &github.Response{Response: &http.Response{StatusCode: http.StatusOK, Header: http.Header{}}, NextPage: nextPage}
}

func paginate[T any](items []T, opts *github.ListOptions) ([]T, int) {
	perPage, page := defaultPerPage, 1
	if opts != nil {
		if opts.PerPage > 0 {
			perPage = opts.PerPage
		}
		if opts.Page > 1 {
			page = opts.Page
		}
	}
	start := (page - 1) * perPage
	if start >= len(items) {
		return nil, 0
	}
	end := min(start+perPage, len(items))
	next := 0
	if end < len(items) {
		next = page + 1
	}
	return items[start:end], next
}

// ---- object access ---------------------------------------------------------

func (s *Store) cached(key string) (cachedObject, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	c, ok := s.cache[key]
	return c, ok
}

func (s *Store) remember(key, etag string, raw []byte, id int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.cache) >= maxCachedObjects {
		s.cache = map[string]cachedObject{}
	}
	s.cache[key] = cachedObject{etag: etag, raw: raw}
	if id != 0 {
		s.ids[id] = key
	}
	for prefix, l := range s.listings {
		if strings.HasPrefix(key, prefix) {
			l.etags[key] = etag
		}
	}
}

// listedETag returns the ETag of key in a listing that is still fresh.
func (s *Store) listedETag(key string) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	for prefix, l := range s.listings {
		if strings.HasPrefix(key, prefix) && s.now().Sub(l.at) < s.ListTTL {
			return l.etags[key]
		}
	}
	return ""
}

// Invalidate drops the listings that hold an object another writer changed,
// so the next read lists again instead of reusing a listing younger than
// ListTTL. bucket "" matches any bucket.
func (s *Store) Invalidate(bucket, key string) {
	if bucket != "" && bucket != s.bucket {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for prefix := range s.listings {
		if strings.HasPrefix(key, prefix) {
			delete(s.listings, prefix)
		}
	}
}

// taskListing lists a task prefix, or reuses a listing younger than ListTTL.
func (s *Store) taskListing(ctx context.Context, prefix string) ([]listedObject, error) {
	s.mu.Lock()
	if l, ok := s.listings[prefix]; ok && s.now().Sub(l.at) < s.ListTTL {
		out := make([]listedObject, 0, len(l.etags))
		for k, e := range l.etags {
			out = append(out, listedObject{key: k, etag: e})
		}
		s.mu.Unlock()
		return out, nil
	}
	s.mu.Unlock()
	at := s.now()
	objs, err := s.list(ctx, prefix)
	if err != nil {
		return nil, err
	}
	l := &listing{at: at, etags: make(map[string]string, len(objs))}
	for _, o := range objs {
		l.etags[o.key] = o.etag
	}
	s.mu.Lock()
	s.listings[prefix] = l
	s.mu.Unlock()
	return objs, nil
}

// read returns the current body of key. knownETag, when set, is the ETag a
// listing just reported: a cached body with that ETag is used without a request.
// Otherwise a fresh listing's ETag is used, unless fresh is set (before a
// conditional write), and failing that a conditional GET is made.
func (s *Store) read(ctx context.Context, key, knownETag string, fresh bool) (*document, string, error) {
	if knownETag == "" && !fresh {
		knownETag = s.listedETag(key)
	}
	c, ok := s.cached(key)
	if ok && knownETag != "" && c.etag == knownETag {
		doc, err := decode(c.raw)
		return doc, c.etag, err
	}
	in := &awss3.GetObjectInput{Bucket: aws.String(s.bucket), Key: aws.String(key)}
	if ok {
		in.IfNoneMatch = aws.String(c.etag)
	}
	out, err := s.api.GetObject(ctx, in)
	if err != nil {
		if ok && isNotModified(err) {
			doc, derr := decode(c.raw)
			return doc, c.etag, derr
		}
		return nil, "", fmt.Errorf("get s3://%s/%s: %w", s.bucket, key, err)
	}
	defer func() { _ = out.Body.Close() }()
	raw, err := io.ReadAll(out.Body)
	if err != nil {
		return nil, "", fmt.Errorf("read s3://%s/%s: %w", s.bucket, key, err)
	}
	doc, err := decode(raw)
	if err != nil {
		return nil, "", fmt.Errorf("decode s3://%s/%s: %w", s.bucket, key, err)
	}
	etag := aws.ToString(out.ETag)
	s.remember(key, etag, raw, doc.Deployment.GetID())
	return doc, etag, nil
}

func decode(raw []byte) (*document, error) {
	doc := &document{}
	if err := json.Unmarshal(raw, doc); err != nil {
		return nil, err
	}
	if doc.Deployment == nil {
		return nil, errors.New("object has no deployment")
	}
	return doc, nil
}

// write puts doc at key. With ifMatch "" the object must not exist yet.
func (s *Store) write(ctx context.Context, key string, doc *document, ifMatch string) error {
	doc.Version = documentVersion
	raw, err := json.Marshal(doc)
	if err != nil {
		return err
	}
	in := &awss3.PutObjectInput{
		Bucket:      aws.String(s.bucket),
		Key:         aws.String(key),
		Body:        bytes.NewReader(raw),
		ContentType: aws.String("application/json"),
	}
	if ifMatch == "" {
		in.IfNoneMatch = aws.String("*")
	} else {
		in.IfMatch = aws.String(ifMatch)
	}
	out, err := s.api.PutObject(ctx, in)
	if err != nil {
		return err
	}
	s.remember(key, aws.ToString(out.ETag), raw, doc.Deployment.GetID())
	return nil
}

type listedObject struct {
	key  string
	etag string
}

func (s *Store) list(ctx context.Context, prefix string) ([]listedObject, error) {
	var out []listedObject
	in := &awss3.ListObjectsV2Input{Bucket: aws.String(s.bucket), Prefix: aws.String(prefix)}
	for {
		page, err := s.api.ListObjectsV2(ctx, in)
		if err != nil {
			return nil, fmt.Errorf("list s3://%s/%s: %w", s.bucket, prefix, err)
		}
		for _, o := range page.Contents {
			out = append(out, listedObject{key: aws.ToString(o.Key), etag: aws.ToString(o.ETag)})
		}
		if !aws.ToBool(page.IsTruncated) || page.NextContinuationToken == nil {
			return out, nil
		}
		in.ContinuationToken = page.NextContinuationToken
	}
}

// keyOf finds the object key of a deployment ID: from the IDs seen so far, or
// by listing the project once.
func (s *Store) keyOf(ctx context.Context, owner, repo string, id int64) (string, error) {
	s.mu.Lock()
	key, ok := s.ids[id]
	s.mu.Unlock()
	if ok {
		return key, nil
	}
	objs, err := s.list(ctx, ProjectPrefix(s.prefix, owner, repo))
	if err != nil {
		return "", err
	}
	suffix := "/" + fmt.Sprintf("%020d", id) + objectSuffix
	for _, o := range objs {
		if strings.HasSuffix(o.key, suffix) {
			s.mu.Lock()
			s.ids[id] = o.key
			s.mu.Unlock()
			return o.key, nil
		}
	}
	return "", &NotFoundError{ID: id}
}

// NotFoundError is returned for a deployment ID that does not exist.
type NotFoundError struct{ ID int64 }

func (e *NotFoundError) Error() string { return fmt.Sprintf("deployment %d not found", e.ID) }

// ---- GitHub Deployments API subset ----------------------------------------

// ListDeployments lists deployments newest first, filtered like GitHub's API.
// Task should be set; without it the whole project is listed.
func (s *Store) ListDeployments(ctx context.Context, owner, repo string, opts *github.DeploymentsListOptions) ([]*github.Deployment, *github.Response, error) {
	if err := validateSegment("owner", owner); err != nil {
		return nil, nil, err
	}
	if err := validateSegment("repo", repo); err != nil {
		return nil, nil, err
	}
	if opts == nil {
		opts = &github.DeploymentsListOptions{}
	}
	var objs []listedObject
	var err error
	if opts.Task != "" {
		objs, err = s.taskListing(ctx, TaskPrefix(s.prefix, owner, repo, opts.Task))
	} else {
		objs, err = s.list(ctx, ProjectPrefix(s.prefix, owner, repo))
	}
	if err != nil {
		return nil, nil, err
	}
	var deps []*github.Deployment
	for _, o := range objs {
		_, _, task, environment, _, ok := ParseKey(s.prefix, o.key)
		if !ok || (opts.Task != "" && task != opts.Task) || (opts.Environment != "" && environment != opts.Environment) {
			continue
		}
		doc, _, err := s.read(ctx, o.key, o.etag, false)
		if err != nil {
			return nil, nil, err
		}
		d := doc.Deployment
		if opts.Ref != "" && d.GetRef() != opts.Ref && d.GetSHA() != opts.Ref {
			continue
		}
		if opts.SHA != "" && d.GetSHA() != opts.SHA {
			continue
		}
		deps = append(deps, d)
	}
	sort.SliceStable(deps, func(i, j int) bool { return deps[i].GetID() > deps[j].GetID() })
	page, next := paginate(deps, &opts.ListOptions)
	return page, okResponse(next), nil
}

// GetDeployment returns one deployment.
func (s *Store) GetDeployment(ctx context.Context, owner, repo string, id int64) (*github.Deployment, *github.Response, error) {
	key, err := s.keyOf(ctx, owner, repo, id)
	if err != nil {
		return nil, nil, err
	}
	doc, _, err := s.read(ctx, key, "", false)
	if err != nil {
		return nil, nil, err
	}
	return doc.Deployment, okResponse(0), nil
}

// CreateDeployment creates a deployment. Required contexts, auto merge and the
// production and transient flags have no meaning here and are dropped.
func (s *Store) CreateDeployment(ctx context.Context, owner, repo string, req *github.DeploymentRequest) (*github.Deployment, *github.Response, error) {
	if err := validateSegment("owner", owner); err != nil {
		return nil, nil, err
	}
	if err := validateSegment("repo", repo); err != nil {
		return nil, nil, err
	}
	if req == nil || req.GetTask() == "" || req.GetEnvironment() == "" || req.GetRef() == "" {
		return nil, nil, errors.New("s3 backend: deployment needs ref, task and environment")
	}
	var payload json.RawMessage
	if b, ok := req.Payload.([]byte); ok && json.Valid(b) {
		// Already JSON (GitHub would receive it base64-encoded): keep it readable.
		payload = json.RawMessage(b)
	} else if req.Payload != nil {
		raw, err := json.Marshal(req.Payload)
		if err != nil {
			return nil, nil, fmt.Errorf("marshal payload: %w", err)
		}
		payload = raw
	}
	for attempt := 0; attempt < maxWriteAttempts; attempt++ {
		id := s.nextID()
		now := github.Timestamp{Time: s.now().UTC()}
		key := s.objectKey(owner, repo, req.GetTask(), req.GetEnvironment(), id)
		dep := &github.Deployment{
			ID:          github.Int64(id),
			Ref:         req.Ref,
			SHA:         req.Ref,
			Task:        req.Task,
			Environment: req.Environment,
			Description: req.Description,
			Payload:     payload,
			CreatedAt:   &now,
			UpdatedAt:   &now,
			URL:         github.String("s3://" + s.bucket + "/" + key),
		}
		err := s.write(ctx, key, &document{Deployment: dep}, "")
		if err == nil {
			return dep, okResponse(0), nil
		}
		if !isPreconditionFailed(err) && !isConflict(err) {
			return nil, nil, fmt.Errorf("put s3://%s/%s: %w", s.bucket, key, err)
		}
	}
	return nil, nil, errors.New("s3 backend: could not allocate a deployment ID")
}

// ListDeploymentStatuses lists statuses of a deployment, newest first.
func (s *Store) ListDeploymentStatuses(ctx context.Context, owner, repo string, id int64, opts *github.ListOptions) ([]*github.DeploymentStatus, *github.Response, error) {
	key, err := s.keyOf(ctx, owner, repo, id)
	if err != nil {
		return nil, nil, err
	}
	doc, _, err := s.read(ctx, key, "", false)
	if err != nil {
		return nil, nil, err
	}
	statuses := make([]*github.DeploymentStatus, 0, len(doc.Statuses))
	for i := len(doc.Statuses) - 1; i >= 0; i-- {
		statuses = append(statuses, doc.Statuses[i])
	}
	page, next := paginate(statuses, opts)
	return page, okResponse(next), nil
}

// CreateDeploymentStatus appends a status. auto_inactive is not implemented:
// no other deployment is ever marked inactive (the controller always disables it).
func (s *Store) CreateDeploymentStatus(ctx context.Context, owner, repo string, id int64, req *github.DeploymentStatusRequest) (*github.DeploymentStatus, *github.Response, error) {
	if req == nil || req.GetState() == "" {
		return nil, nil, errors.New("s3 backend: deployment status needs a state")
	}
	key, err := s.keyOf(ctx, owner, repo, id)
	if err != nil {
		return nil, nil, err
	}
	for attempt := 0; attempt < maxWriteAttempts; attempt++ {
		doc, etag, err := s.read(ctx, key, "", true)
		if err != nil {
			return nil, nil, err
		}
		now := github.Timestamp{Time: s.now().UTC()}
		status := &github.DeploymentStatus{
			ID:             github.Int64(s.nextID()),
			State:          req.State,
			Description:    req.Description,
			Environment:    req.Environment,
			EnvironmentURL: req.EnvironmentURL,
			LogURL:         req.LogURL,
			CreatedAt:      &now,
			UpdatedAt:      &now,
		}
		if status.Environment == nil {
			status.Environment = doc.Deployment.Environment
		}
		doc.Statuses = append(doc.Statuses, status)
		doc.Deployment.UpdatedAt = &now
		err = s.write(ctx, key, doc, etag)
		if err == nil {
			return status, okResponse(0), nil
		}
		if !isPreconditionFailed(err) && !isConflict(err) {
			return nil, nil, fmt.Errorf("put s3://%s/%s: %w", s.bucket, key, err)
		}
		if err := backoff(ctx, attempt); err != nil {
			return nil, nil, err
		}
	}
	return nil, nil, fmt.Errorf("s3 backend: too many concurrent updates of deployment %d", id)
}

// backoff sleeps a jittered, growing delay after a lost write race.
func backoff(ctx context.Context, attempt int) error {
	d := time.Duration(rand.Int64N(int64(10*time.Millisecond) << min(attempt, 6)))
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

// ---- errors ----------------------------------------------------------------

func errorCode(err error) string {
	var ae smithy.APIError
	if errors.As(err, &ae) {
		return ae.ErrorCode()
	}
	return ""
}

func httpStatus(err error) int {
	var re *smithyhttp.ResponseError
	if errors.As(err, &re) {
		return re.HTTPStatusCode()
	}
	return 0
}

func isNotModified(err error) bool {
	return httpStatus(err) == http.StatusNotModified || errorCode(err) == "NotModified"
}

func isPreconditionFailed(err error) bool {
	return httpStatus(err) == http.StatusPreconditionFailed || errorCode(err) == "PreconditionFailed"
}

func isConflict(err error) bool {
	return httpStatus(err) == http.StatusConflict || errorCode(err) == "ConditionalRequestConflict"
}
