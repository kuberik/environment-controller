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

package s3

import (
	"bytes"
	"context"
	"crypto/md5" //nolint:gosec // ETags only, like S3.
	"encoding/hex"
	"io"
	"sort"
	"strings"
	"sync"

	"github.com/aws/aws-sdk-go-v2/aws"
	awss3 "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
)

// MemoryObjects is an in-memory ObjectAPI for tests. It honours If-Match,
// If-None-Match, prefixes and pagination like S3, and counts requests.
type MemoryObjects struct {
	mu      sync.Mutex
	objects map[string][]byte
	// PageSize is the ListObjectsV2 page size (default 1000).
	PageSize int
	Calls    map[string]int
}

// NewMemoryObjects returns an empty bucket.
func NewMemoryObjects() *MemoryObjects {
	return &MemoryObjects{objects: map[string][]byte{}, Calls: map[string]int{}}
}

func etagOf(b []byte) string {
	sum := md5.Sum(b) //nolint:gosec // ETags only.
	return `"` + hex.EncodeToString(sum[:]) + `"`
}

// Keys returns every key, sorted.
func (m *MemoryObjects) Keys() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	keys := make([]string, 0, len(m.objects))
	for k := range m.objects {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

// Object returns the body of key.
func (m *MemoryObjects) Object(key string) ([]byte, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	b, ok := m.objects[key]
	return b, ok
}

// CallCount returns how many requests of op ("ListObjectsV2", "GetObject", "PutObject") were made.
func (m *MemoryObjects) CallCount(op string) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.Calls[op]
}

func apiError(code string) error {
	return &smithy.GenericAPIError{Code: code, Message: code}
}

// ListObjectsV2 implements ObjectAPI.
func (m *MemoryObjects) ListObjectsV2(_ context.Context, in *awss3.ListObjectsV2Input, _ ...func(*awss3.Options)) (*awss3.ListObjectsV2Output, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.Calls["ListObjectsV2"]++
	prefix := aws.ToString(in.Prefix)
	var keys []string
	for k := range m.objects {
		if strings.HasPrefix(k, prefix) && k > aws.ToString(in.ContinuationToken) {
			keys = append(keys, k)
		}
	}
	sort.Strings(keys)
	size := m.PageSize
	if size <= 0 {
		size = 1000
	}
	out := &awss3.ListObjectsV2Output{IsTruncated: aws.Bool(false)}
	if len(keys) > size {
		keys = keys[:size]
		out.IsTruncated = aws.Bool(true)
		out.NextContinuationToken = aws.String(keys[len(keys)-1])
	}
	for _, k := range keys {
		out.Contents = append(out.Contents, types.Object{Key: aws.String(k), ETag: aws.String(etagOf(m.objects[k]))})
	}
	return out, nil
}

// GetObject implements ObjectAPI.
func (m *MemoryObjects) GetObject(_ context.Context, in *awss3.GetObjectInput, _ ...func(*awss3.Options)) (*awss3.GetObjectOutput, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.Calls["GetObject"]++
	b, ok := m.objects[aws.ToString(in.Key)]
	if !ok {
		return nil, apiError("NoSuchKey")
	}
	etag := etagOf(b)
	if in.IfNoneMatch != nil && aws.ToString(in.IfNoneMatch) == etag {
		return nil, apiError("NotModified")
	}
	return &awss3.GetObjectOutput{Body: io.NopCloser(bytes.NewReader(bytes.Clone(b))), ETag: aws.String(etag)}, nil
}

// PutObject implements ObjectAPI.
func (m *MemoryObjects) PutObject(_ context.Context, in *awss3.PutObjectInput, _ ...func(*awss3.Options)) (*awss3.PutObjectOutput, error) {
	body, err := io.ReadAll(in.Body)
	if err != nil {
		return nil, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.Calls["PutObject"]++
	key := aws.ToString(in.Key)
	cur, exists := m.objects[key]
	if aws.ToString(in.IfNoneMatch) == "*" && exists {
		return nil, apiError("PreconditionFailed")
	}
	if in.IfMatch != nil && (!exists || etagOf(cur) != aws.ToString(in.IfMatch)) {
		return nil, apiError("PreconditionFailed")
	}
	m.objects[key] = body
	return &awss3.PutObjectOutput{ETag: aws.String(etagOf(body))}, nil
}

// Put writes key unconditionally (to simulate another writer).
func (m *MemoryObjects) Put(key string, body []byte) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.objects[key] = body
}
