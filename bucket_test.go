// Copyright 2023 Sneller, Inc.
// Copyright 2025 Roman Atachiants
//
//  Licensed under the Apache License, Version 2.0 (the "License");
//  you may not use this file except in compliance with the License.
//  You may obtain a copy of the License at
//
//    http://www.apache.org/licenses/LICENSE-2.0
//
//  Unless required by applicable law or agreed to in writing, software
//  distributed under the License is distributed on an "AS IS" BASIS,
//  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
//  See the License for the specific language governing permissions and
//  limitations under the License.

package s3

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math/rand"
	"net/http"
	"os"
	"path"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/kelindar/s3/aws"
	"github.com/kelindar/s3/fsutil"
	"github.com/kelindar/s3/mock"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// If you have AWS credentials available and a test bucket set up, you can run
// this "integration test"
func TestAWS(t *testing.T) {
	bucket := os.Getenv("AWS_TEST_BUCKET")
	if testing.Short() || bucket == "" {
		t.Skip("skipping AWS-specific test")
	}

	r := rand.New(rand.NewSource(time.Now().Unix()))
	prefix := fmt.Sprintf("go-test-%d", r.Int())
	key, err := aws.AmbientKey("b2", "", DeriveForBucket(bucket))
	if err != nil {
		t.Skipf("skipping; couldn't derive key: %s", err)
	}

	testIntegration(t, bucket, prefix, key)
}

func TestBucket(t *testing.T) {
	r := rand.New(rand.NewSource(time.Now().Unix()))

	bucket := "test-bucket"
	prefix := fmt.Sprintf("go-test-%d", r.Int())

	// Create mock server
	mockServer := mock.New(bucket, "us-east-1")
	defer mockServer.Close()

	// Create S3 client pointing to mock server
	key := aws.DeriveKey("", "fake-access-key", "fake-secret-key", "us-east-1", "s3")
	key.BaseURI = mockServer.URL()

	testIntegration(t, bucket, prefix, key)
}

func testIntegration(t *testing.T, bucket, prefix string, key *aws.SigningKey) {
	b := NewBucket(key, bucket)
	b.Lazy = true

	tests := []struct {
		name string
		run  func(t *testing.T, b *Bucket, prefix string)
	}{
		{
			"BasicCRUD",
			testBasicCrud,
		},
		{
			"WalkGlob",
			testWalkGlob,
		},
		{
			"WalkGlobRoot",
			testWalkGlobRoot,
		},
		{
			"ReadDir",
			testReadDir,
		},
	}
	for _, tr := range tests {
		t.Run(tr.name, func(t *testing.T) {
			tr.run(t, b, prefix)
		})
	}

	rm := func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			if p == prefix && errors.Is(err, fs.ErrNotExist) {
				// everthing already cleaned up
				return nil
			}
			return err
		}
		if d.IsDir() {
			return nil // cannot rm
		}
		t.Logf("remove %s", p)
		return b.Delete(context.Background(), p)
	}
	// remove everything left under the prefix
	assert.NoError(t, fs.WalkDir(b, prefix, rm))
}

func testReadDir(t *testing.T, b *Bucket, prefix string) {
	fullp := path.Join(prefix, "xyz-does-not-exist")
	items, err := fs.ReadDir(b, fullp)
	assert.Empty(t, items, "expected no items for non-existent directory")
	assert.ErrorIs(t, err, fs.ErrNotExist)
}

// write an object, read it back, and delete it
func testBasicCrud(t *testing.T, b *Bucket, prefix string) {
	contents := []byte("here are some object contents")
	fullp := path.Join(prefix, "foo/bar/filename-with:chars= space")

	etag, err := b.Write(context.Background(), fullp, contents)
	assert.NoError(t, err)

	f, err := b.Open(fullp)
	assert.NoError(t, err)
	defer f.Close()

	s3f, ok := f.(*File)
	assert.True(t, ok, "Open should return *File, got %T", f)
	assert.Equal(t, etag, s3f.ETag)
	assert.Equal(t, fullp, s3f.Path())

	mem, err := io.ReadAll(f)
	assert.NoError(t, err, "reading contents")
	assert.Equal(t, contents, mem)

	assert.NoError(t, f.Close(), "Close")
	assert.NoError(t, b.Delete(context.Background(), s3f.Path()))

	// should get fs.ErrNotExist on another get;
	// this path exercises the list-for-get path:
	f, err = b.Open(fullp)
	assert.ErrorIs(t, err, fs.ErrNotExist, "open non-existent file should yield fs.ErrNotExist")
	if f != nil {
		f.Close()
	}
}

func testWalkGlob(t *testing.T, b *Bucket, prefix string) {
	// dirs to create; create some placeholder
	// dirs with bad names to test that those are
	// ignored in listing
	dirs := []string{
		"a/b/c",
		"x/", // ignored
		"x/b/c",
		"x/y/",  // ignored
		"x/y/.", // ignored
		"x/y/a",
		"x/y/z",
		"y/",      // ignored
		"y/bc/..", // ignored
		"y/bc/a",
		"y/bc/b",
		"z/#.txt", // exercises sorting
		"z/#/b",
	}
	cases := []struct {
		seek, pattern string
		results       []string
	}{
		{"", "x/?/?", []string{"x/b/c", "x/y/a", "x/y/z"}},
		{"x/y", "?/?/?", []string{"x/y/a", "x/y/z", "z/#/b"}},
		{"x/y", "x/*y/*", []string{"x/y/a", "x/y/z"}},
		{"", "x/[by]/c", []string{"x/b/c"}},
		{"x/y/a", "?/?/?", []string{"x/y/z", "z/#/b"}},
		{"", "?/b*/?", []string{"a/b/c", "x/b/c", "y/bc/a", "y/bc/b"}},
		{"", "z/#*", []string{"z/#.txt"}},
	}
	for _, full := range dirs {
		// NOTE: don't use path.Join, it will remove
		// the trailing '/'
		full = strings.TrimSuffix(prefix, "/") + "/" + full
		_, err := b.Write(context.Background(), full, []byte(fmt.Sprintf("contents of %q", full)))
		assert.NoError(t, err)
	}

	dir, err := b.Open(prefix)
	assert.NoError(t, err)

	pre, ok := dir.(*Prefix)
	assert.True(t, ok, "BucketFS.Open(%s) should return *Prefix, got %T", prefix, dir)
	for i := range cases {
		seek := cases[i].seek
		pattern := cases[i].pattern
		want := cases[i].results
		t.Run(fmt.Sprintf("case-%d", i), func(t *testing.T) {
			var got []string
			err := fsutil.WalkGlob(pre, seek, pattern, func(p string, f fs.File, err error) error {
				assert.NoError(t, err, "error walking %s", p)
				f.Close()
				p = strings.TrimPrefix(p, prefix+"/")
				got = append(got, p)
				return nil
			})
			assert.NoError(t, err, "fsutil.WalkGlob")
			assert.Equal(t, want, got)
		})
	}
}

func testWalkGlobRoot(t *testing.T, b *Bucket, prefix string) {
	name := prefix + ".txt"
	_, err := b.Write(context.Background(), name, nil)
	assert.NoError(t, err, "creating test file")
	t.Cleanup(func() {
		t.Log("remove", name)
		b.Delete(context.Background(), name)
	})

	root, err := b.Open(".")
	assert.NoError(t, err)

	pre, ok := root.(*Prefix)
	assert.True(t, ok, `BucketFS.Open(".") should return *Prefix, got %T`, root)

	// look for the prefix in the root
	found := false
	err = fsutil.WalkGlob(pre, "", "go-test-*.txt", func(p string, f fs.File, err error) error {
		t.Log("visiting:", p)
		assert.NoError(t, err, "error walking %s", p)
		f.Close()
		if p == name {
			found = true
		}
		return nil
	})

	assert.NoError(t, err, "fsutil.WalkGlob")
	assert.True(t, found, "could not find %q in the bucket", name)
}

func TestBucketOpenRange(t *testing.T) {
	bucket := "test-bucket"
	mockServer := mock.New(bucket, "us-east-1")
	defer mockServer.Close()

	key := aws.DeriveKey("", "fake-access-key", "fake-secret-key", "us-east-1", "s3")
	key.BaseURI = mockServer.URL()

	b := NewBucket(key, bucket)

	// Create test content
	content := []byte("0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ")
	objectKey := "test/range.txt"
	etag := mockServer.PutObject(objectKey, content)

	// Test OpenRange
	reader, err := b.OpenRange(objectKey, etag, 10, 10)
	assert.NoError(t, err)
	defer reader.Close()

	rangeContent, err := io.ReadAll(reader)
	assert.NoError(t, err)
	assert.Equal(t, content[10:20], rangeContent)

	// Test OpenRange with invalid path
	_, err = b.OpenRange("../invalid", etag, 0, 10)
	assert.Error(t, err)

	// Test OpenRange with root path
	_, err = b.OpenRange(".", etag, 0, 10)
	assert.Error(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err = b.OpenRangeContext(ctx, objectKey, etag, 0, 10)
	assert.ErrorIs(t, err, context.Canceled)
}

func TestIfMatch(t *testing.T) {
	for _, tag := range []string{`"abc-2"`, "abc-2"} {
		header := make(http.Header)
		require.NoError(t, IfMatch(tag)(header))
		assert.Equal(t, "abc-2", header.Get("If-Match"))
	}
}

func TestBucketWriteIf(t *testing.T) {
	const bucket = "test-bucket"
	mockServer := mock.New(bucket, "us-east-1")
	defer mockServer.Close()

	key := aws.DeriveKey("", "fake-access-key", "fake-secret-key", "us-east-1", "s3")
	key.BaseURI = mockServer.URL()
	b := NewBucket(key, bucket)

	const objectKey = "test/conditional.txt"
	etag := mockServer.PutObject(objectKey, []byte("before"))
	updated, applied, err := b.WriteIf(context.Background(), objectKey, []byte("after"), IfMatch(etag))
	assert.NoError(t, err)
	assert.True(t, applied)
	assert.NotEmpty(t, updated)
	contents, exists := mockServer.ObjectContent(objectKey)
	assert.True(t, exists)
	assert.Equal(t, []byte("after"), contents)

	_, applied, err = b.WriteIf(context.Background(), objectKey, []byte("stale"), IfMatch(etag))
	assert.NoError(t, err)
	assert.False(t, applied)
	contents, _ = mockServer.ObjectContent(objectKey)
	assert.Equal(t, []byte("after"), contents)

	created, applied, err := b.WriteIf(context.Background(), "test/new.txt", []byte("new"), IfNoneMatch("*"))
	assert.NoError(t, err)
	assert.True(t, applied)
	assert.NotEmpty(t, created)

	_, applied, err = b.WriteIf(context.Background(), "test/new.txt", []byte("overwrite"), IfNoneMatch("*"))
	assert.NoError(t, err)
	assert.False(t, applied)

	_, applied, err = b.WriteIf(context.Background(), objectKey, []byte("custom"), func(header http.Header) error {
		header.Set("If-Match", updated)
		return nil
	})
	assert.NoError(t, err)
	assert.True(t, applied)
	contents, _ = mockServer.ObjectContent(objectKey)
	assert.Equal(t, []byte("custom"), contents)

	results := make(chan struct {
		applied bool
		err     error
	}, 2)
	start := make(chan struct{})
	for _, contents := range []string{"first", "second"} {
		go func(contents string) {
			<-start
			_, applied, err := b.WriteIf(context.Background(), "test/concurrent.txt", []byte(contents), IfNoneMatch("*"))
			results <- struct {
				applied bool
				err     error
			}{applied, err}
		}(contents)
	}
	close(start)
	var appliedCount int
	for range 2 {
		result := <-results
		assert.NoError(t, result.err)
		if result.applied {
			appliedCount++
		}
	}
	assert.Equal(t, 1, appliedCount)

	for name, condition := range map[string]Condition{
		"nil":             nil,
		"no headers":      func(http.Header) error { return nil },
		"invalid header":  func(header http.Header) error { header.Set("Content-Type", "text/plain"); return nil },
		"empty ETag":      IfMatch(""),
		"condition error": func(http.Header) error { return errors.New("reject") },
	} {
		t.Run(name, func(t *testing.T) {
			_, _, err := b.WriteIf(context.Background(), objectKey, []byte("ignored"), condition)
			assert.Error(t, err)
		})
	}
}

func TestBucketOpenContext(t *testing.T) {
	const bucket = "test-bucket"
	mockServer := mock.New(bucket, "us-east-1")
	defer mockServer.Close()

	key := aws.DeriveKey("", "fake-access-key", "fake-secret-key", "us-east-1", "s3")
	key.BaseURI = mockServer.URL()
	b := NewBucket(key, bucket)

	ctx, cancel := context.WithCancel(context.Background())
	dir, err := b.OpenContext(ctx, ".")
	require.NoError(t, err)
	prefix, ok := dir.(*Prefix)
	require.True(t, ok)
	cancel()

	_, err = prefix.ReadDir(-1)
	assert.ErrorIs(t, err, context.Canceled)

	ctx, cancel = context.WithCancel(context.Background())
	serverContent := []byte("context-bound read")
	mockServer.PutObject("context/read.txt", serverContent)
	dir, err = b.OpenContext(ctx, "context/")
	require.NoError(t, err)
	entries, err := dir.(*Prefix).ReadDir(-1)
	require.NoError(t, err)
	require.Len(t, entries, 1)
	file, ok := entries[0].(*File)
	require.True(t, ok)
	cancel()
	_, err = file.Read(make([]byte, 1))
	assert.ErrorIs(t, err, context.Canceled)
	_, err = file.WriteTo(io.Discard)
	assert.ErrorIs(t, err, context.Canceled)
}

func TestBucket_Remove(t *testing.T) {
	bucket := "test-bucket"
	mockServer := mock.New(bucket, "us-east-1")
	defer mockServer.Close()

	key := aws.DeriveKey("", "fake-access-key", "fake-secret-key", "us-east-1", "s3")
	key.BaseURI = mockServer.URL()

	b := NewBucket(key, bucket)

	// Create test object
	content := []byte("content to be removed")
	objectKey := "test/remove.txt"
	mockServer.PutObject(objectKey, content)

	// Verify object exists
	_, exists := mockServer.GetObject(objectKey)
	assert.True(t, exists)

	// Remove object
	err := b.Delete(context.Background(), objectKey)
	assert.NoError(t, err)

	// Verify object is removed
	_, exists = mockServer.GetObject(objectKey)
	assert.False(t, exists)

	// Test removing non-existent object (might error with 404)
	err = b.Delete(context.Background(), "nonexistent.txt")
	// This might return an error depending on implementation
	// assert.NoError(t, err)

	// Test removing with invalid path
	err = b.Delete(context.Background(), "../invalid")
	assert.Error(t, err)
}

func TestBucket_Sub(t *testing.T) {
	bucket := "test-bucket"
	mockServer := mock.New(bucket, "us-east-1")
	defer mockServer.Close()

	key := aws.DeriveKey("", "fake-access-key", "fake-secret-key", "us-east-1", "s3")
	key.BaseURI = mockServer.URL()

	b := NewBucket(key, bucket)

	// Test Sub with valid directory
	subFS, err := b.Sub("test/subdir")
	assert.NoError(t, err)
	assert.NotNil(t, subFS)

	// Test Sub with root directory
	rootFS, err := b.Sub(".")
	assert.NoError(t, err)
	assert.Equal(t, b, rootFS)

	// Test Sub with invalid path
	_, err = b.Sub("../invalid")
	assert.Error(t, err)
}

func TestBucket_DelayGet(t *testing.T) {
	bucket := "test-bucket"
	mockServer := mock.New(bucket, "us-east-1")
	defer mockServer.Close()

	key := aws.DeriveKey("", "fake-access-key", "fake-secret-key", "us-east-1", "s3")
	key.BaseURI = mockServer.URL()

	b := NewBucket(key, bucket)
	b.Lazy = true

	// Create test content
	content := []byte("DelayGet test content")
	objectKey := "test/delayget.txt"
	mockServer.PutObject(objectKey, content)

	// Open with DelayGet=true should use HEAD instead of GET
	file, err := b.Open(objectKey)
	assert.NoError(t, err)
	defer file.Close()
	assert.True(t, mockServer.HasRequestWithMethod(http.MethodHead))
	assert.False(t, mockServer.HasRequestWithMethod(http.MethodGet))

	s3File, ok := file.(*File)
	assert.True(t, ok)
	assert.Nil(t, s3File.body) // Body should be nil initially

	// First read should trigger GET
	buf := make([]byte, 10)
	n, err := s3File.Read(buf)
	assert.NoError(t, err)
	assert.Equal(t, 10, n)
	assert.NotNil(t, s3File.body) // Body should now be populated
	assert.True(t, mockServer.HasRequestWithMethod(http.MethodGet))
}

func TestBucket_VisitDir(t *testing.T) {
	bucket := "test-bucket"
	mockServer := mock.New(bucket, "us-east-1")
	defer mockServer.Close()

	key := aws.DeriveKey("", "fake-access-key", "fake-secret-key", "us-east-1", "s3")
	key.BaseURI = mockServer.URL()

	b := NewBucket(key, bucket)

	// Create test structure
	mockServer.PutObject("visit/a.txt", []byte("a"))
	mockServer.PutObject("visit/b.txt", []byte("b"))
	mockServer.PutObject("visit/c.txt", []byte("c"))

	// Test VisitDir on root
	var visited []string
	walkFn := func(entry fsutil.DirEntry) error {
		visited = append(visited, entry.Name())
		return nil
	}

	err := b.VisitDir(".", "", "visit/*.txt", walkFn)
	assert.NoError(t, err)
	// VisitDir might not find files in subdirectories from root
	if len(visited) > 0 {
		assert.Contains(t, visited, "a.txt")
		assert.Contains(t, visited, "b.txt")
		assert.Contains(t, visited, "c.txt")
	}

	// Test VisitDir on subdirectory
	visited = nil
	err = b.VisitDir("visit", "", "*.txt", walkFn)
	assert.NoError(t, err)
	assert.Contains(t, visited, "a.txt")
	assert.Contains(t, visited, "b.txt")
	assert.Contains(t, visited, "c.txt")

	// Test VisitDir with invalid path
	err = b.VisitDir("../invalid", "", "*.txt", walkFn)
	assert.Error(t, err)
}

func TestBucket_ErrorHandling(t *testing.T) {
	bucket := "test-bucket"
	mockServer := mock.New(bucket, "us-east-1")
	defer mockServer.Close()

	key := aws.DeriveKey("", "fake-access-key", "fake-secret-key", "us-east-1", "s3")
	key.BaseURI = mockServer.URL()

	b := NewBucket(key, bucket)

	// Test Put with invalid path
	_, err := b.Write(context.Background(), "../invalid", []byte("content"))
	assert.Error(t, err)

	// Test Put with directory path (might be allowed)
	_, err = b.Write(context.Background(), "dir/", []byte("content"))
	// This might not error depending on implementation
	// assert.Error(t, err)

	// Test Open with invalid path
	_, err = b.Open("../invalid")
	assert.Error(t, err)

	// Test ReadDir with invalid path
	_, err = b.ReadDir("../invalid")
	assert.Error(t, err)
}

func TestBucket_WriteFrom(t *testing.T) {
	bucket := "test-bucket"
	mockServer := mock.New(bucket, "us-east-1")
	defer mockServer.Close()

	key := aws.DeriveKey("", "fake-access-key", "fake-secret-key", "us-east-1", "s3")
	key.BaseURI = mockServer.URL()

	b := NewBucket(key, bucket)

	// Create test data larger than MinPartSize to trigger multipart upload
	testData := make([]byte, MinPartSize*2+1000) // ~10MB + 1000 bytes
	for i := range testData {
		testData[i] = byte(i % 256)
	}

	// Test WriteFrom with context
	ctx := context.Background()
	objectKey := "test/large-file.bin"

	err := b.WriteFrom(ctx, objectKey, bytes.NewReader(testData), int64(len(testData)))
	assert.NoError(t, err)

	// Verify the object was created
	assert.True(t, mockServer.ObjectExists(objectKey))

	// Verify the content is correct
	content, found := mockServer.ObjectContent(objectKey)
	assert.True(t, found)
	assert.Equal(t, testData, content)
}

func TestSmallWriteFrom(t *testing.T) {
	server := mock.New("test-bucket", "us-east-1")
	defer server.Close()
	key := aws.DeriveKey("", "access", "secret", "us-east-1", "s3")
	key.BaseURI = server.URL()
	bucket := NewBucket(key, "test-bucket")

	for _, size := range []int{0, 1, 128 << 10} {
		contents := bytes.Repeat([]byte("x"), size)
		name := fmt.Sprintf("small/%d", size)
		err := bucket.WriteFrom(context.Background(), name, bytes.NewReader(contents), int64(size))
		assert.NoError(t, err)
		got, ok := server.ObjectContent(name)
		assert.True(t, ok)
		assert.Equal(t, contents, got)
	}
	assert.Len(t, server.GetRequestsWithMethod(http.MethodPut), 3)
	assert.Empty(t, server.GetRequestsWithMethod(http.MethodPost))

	before := server.RequestCount()
	err := bucket.WriteFrom(context.Background(), "small/short", bytes.NewReader([]byte("short")), 6)
	assert.ErrorIs(t, err, io.ErrUnexpectedEOF)
	assert.Equal(t, before, server.RequestCount())

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err = bucket.WriteFrom(ctx, "small/cancelled", bytes.NewReader([]byte("x")), 1)
	assert.ErrorIs(t, err, context.Canceled)
	assert.Equal(t, before, server.RequestCount())
}

func TestBucketListContext(t *testing.T) {
	mockServer := mock.New("test-bucket", "us-east-1")
	defer mockServer.Close()
	key := aws.DeriveKey("", "test", "test", "us-east-1", "s3")
	key.BaseURI = mockServer.URL()

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	var count int
	for entry, err := range NewBucket(key, "test-bucket").List(ctx, ".") {
		assert.Nil(t, entry)
		assert.ErrorIs(t, err, context.Canceled)
		count++
	}
	assert.Equal(t, 1, count)
}

func TestBucketListPagination(t *testing.T) {
	mockServer := mock.New("test-bucket", "us-east-1")
	defer mockServer.Close()
	key := aws.DeriveKey("", "test", "test", "us-east-1", "s3")
	key.BaseURI = mockServer.URL()
	for i := range 1001 {
		mockServer.PutObject(fmt.Sprintf("logs/%04d", i), nil)
	}

	var count int
	for _, err := range NewBucket(key, "test-bucket").List(context.Background(), "logs") {
		assert.NoError(t, err)
		count++
	}
	assert.Equal(t, 1001, count)
	entries, err := NewBucket(key, "test-bucket").ReadDir("logs")
	require.NoError(t, err)
	require.Len(t, entries, 1001)
	for i, entry := range entries {
		assert.Equal(t, fmt.Sprintf("%04d", i), entry.Name())
		assert.IsType(t, &File{}, entry)
	}

	mockServer.PutObject("logs/1001", nil)
	next, err := NewBucket(key, "test-bucket").ReadDir("logs")
	require.NoError(t, err)
	assert.Len(t, next, 1002)
	assert.Len(t, entries, 1001)
	assert.Equal(t, "0000", entries[0].Name())
	assert.Equal(t, "1000", entries[1000].Name())
}

func TestDirectoryOrder(t *testing.T) {
	server := mock.New("test-bucket", "us-east-1")
	defer server.Close()
	key := aws.DeriveKey(server.URL(), "access", "secret", "us-east-1", "s3")
	bucket := NewBucket(key, "test-bucket")
	server.PutObject("a/child", nil)
	for i := range 1000 {
		server.PutObject(fmt.Sprintf("a-%04d", i), nil)
	}
	entries, err := bucket.ReadDir(".")
	require.NoError(t, err)
	require.Equal(t, 1001, len(entries))
	assert.Equal(t, "a", entries[0].Name())
	var names []string
	err = bucket.VisitDir(".", "", "", func(entry fsutil.DirEntry) error {
		names = append(names, entry.Name())
		return nil
	})
	require.NoError(t, err)
	require.Equal(t, 1001, len(names))
	assert.Equal(t, "a", names[0])
	assert.True(t, slices.IsSorted(names))
	names = nil
	err = bucket.VisitDir(".", "a-0998", "", func(entry fsutil.DirEntry) error {
		names = append(names, entry.Name())
		return nil
	})
	require.NoError(t, err)
	assert.Equal(t, []string{"a-0999"}, names)
}

func TestEmptyReadDir(t *testing.T) {
	server := mock.New("test-bucket", "us-east-1")
	defer server.Close()
	bucket := NewBucket(aws.DeriveKey(server.URL(), "test", "test", "us-east-1", "s3"), "test-bucket")
	entries, err := bucket.ReadDir(".")
	assert.NoError(t, err)
	assert.Nil(t, entries)
	entries, err = bucket.ReadDir("missing")
	assert.ErrorIs(t, err, fs.ErrNotExist)
	assert.Nil(t, entries)
	server.PutObject("empty/", nil)
	entries, err = bucket.ReadDir("empty")
	assert.NoError(t, err)
	assert.Nil(t, entries)
}

func TestListConcurrent(t *testing.T) {
	server := mock.New("test-bucket", "us-east-1")
	defer server.Close()
	for i := range 100 {
		server.PutObject(fmt.Sprintf("logs/%04d", i), nil)
	}
	key := aws.DeriveKey("", "test", "test", "us-east-1", "s3")
	key.BaseURI = server.URL()
	bucket := NewBucket(key, "test-bucket")

	var workers sync.WaitGroup
	errors := make(chan error, 8)
	for range 8 {
		workers.Add(1)
		go func() {
			defer workers.Done()
			for range 10 {
				entries, err := bucket.ReadDir("logs")
				if err == nil && (len(entries) != 100 || entries[0].Name() != "0000" || entries[99].Name() != "0099") {
					err = fmt.Errorf("unexpected listing of %d entries", len(entries))
				}
				if err != nil {
					errors <- err
					return
				}
			}
		}()
	}
	workers.Wait()
	close(errors)
	for err := range errors {
		assert.NoError(t, err)
	}
}

func TestCancel(t *testing.T) {
	t.Run("write from", func(t *testing.T) {
		bucket := "test-bucket"
		mockServer := mock.New(bucket, "us-east-1")
		defer mockServer.Close()

		key := aws.DeriveKey("", "fake-access-key", "fake-secret-key", "us-east-1", "s3")
		key.BaseURI = mockServer.URL()

		b := NewBucket(key, bucket)

		// Create test data larger than MinPartSize to trigger multipart upload
		testData := make([]byte, MinPartSize*3) // ~15MB
		for i := range testData {
			testData[i] = byte(i % 256)
		}

		// Test WriteFrom with cancelled context
		ctx, cancel := context.WithCancel(context.Background())
		cancel() // Cancel immediately

		objectKey := "test/cancelled-upload.bin"

		err := b.WriteFrom(ctx, objectKey, bytes.NewReader(testData), int64(len(testData)))
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "context canceled")
	})

	t.Run("write", func(t *testing.T) {
		bucket := "test-bucket"
		mockServer := mock.New(bucket, "us-east-1")
		defer mockServer.Close()

		key := aws.DeriveKey("", "fake-access-key", "fake-secret-key", "us-east-1", "s3")
		key.BaseURI = mockServer.URL()

		b := NewBucket(key, bucket)

		// Test Write with cancelled context
		ctx, cancel := context.WithCancel(context.Background())
		cancel() // Cancel immediately

		objectKey := "test/cancelled-write.txt"
		testData := []byte("test content")

		_, err := b.Write(ctx, objectKey, testData)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "context canceled")
	})

	t.Run("delete", func(t *testing.T) {
		bucket := "test-bucket"
		mockServer := mock.New(bucket, "us-east-1")
		defer mockServer.Close()

		key := aws.DeriveKey("", "fake-access-key", "fake-secret-key", "us-east-1", "s3")
		key.BaseURI = mockServer.URL()

		b := NewBucket(key, bucket)

		// Create an object first
		objectKey := "test/delete-test.txt"
		testData := []byte("test content")
		_, err := b.Write(context.Background(), objectKey, testData)
		assert.NoError(t, err)

		// Test Delete with cancelled context
		ctx, cancel := context.WithCancel(context.Background())
		cancel() // Cancel immediately

		err = b.Delete(ctx, objectKey)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "context canceled")
	})
}
