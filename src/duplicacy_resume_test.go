// Copyright (c) Acrosync LLC. All rights reserved.
// Free for personal use and commercial trial
// Commercial use requires per-user licenses available from https://duplicacy.com

package duplicacy

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"golang.org/x/oauth2"
)

// mockResumeStorage is an in-memory Storage implementing RangeDownloadStorage for deterministic
// testing of chunk download resume, fallback, 416 handling, FindChunk retries, and local caching.
type mockResumeStorage struct {
	StorageBase

	mu    sync.Mutex
	files map[string][]byte

	downloadCalls      int
	downloadRangeCalls int
	rangeOffsets       []int64
	getFileInfoCalls   int

	onGetFileInfo   func(call int, filePath string) error
	onDownload      func(call int, filePath string, data []byte, chunk *Chunk) error
	onDownloadRange func(call int, filePath string, offset int64, data []byte, chunk *Chunk) error
}

func newMockResumeStorage() *mockResumeStorage {
	s := &mockResumeStorage{
		files: make(map[string][]byte),
	}
	s.DerivedStorage = s
	s.SetDefaultNestingLevels([]int{1}, 1)
	return s
}

func (s *mockResumeStorage) ListFiles(threadIndex int, dir string) ([]string, []int64, error) {
	return nil, nil, nil
}

func (s *mockResumeStorage) DeleteFile(threadIndex int, filePath string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.files, filePath)
	return nil
}

func (s *mockResumeStorage) MoveFile(threadIndex int, from string, to string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.files[to] = s.files[from]
	delete(s.files, from)
	return nil
}

func (s *mockResumeStorage) CreateDirectory(threadIndex int, dir string) error {
	return nil
}

func (s *mockResumeStorage) GetFileInfo(threadIndex int, filePath string) (bool, bool, int64, error) {
	s.mu.Lock()
	s.getFileInfoCalls++
	call := s.getFileInfoCalls
	hook := s.onGetFileInfo
	data, ok := s.files[filePath]
	s.mu.Unlock()

	if hook != nil {
		if err := hook(call, filePath); err != nil {
			return false, false, 0, err
		}
	}
	if !ok {
		return false, false, 0, nil
	}
	return true, false, int64(len(data)), nil
}

func (s *mockResumeStorage) DownloadFile(threadIndex int, filePath string, chunk *Chunk) error {
	s.mu.Lock()
	s.downloadCalls++
	call := s.downloadCalls
	hook := s.onDownload
	data, ok := s.files[filePath]
	s.mu.Unlock()

	if !ok {
		return fmt.Errorf("file not found: %s", filePath)
	}
	if hook != nil {
		return hook(call, filePath, data, chunk)
	}
	_, err := chunk.Write(data)
	return err
}

func (s *mockResumeStorage) DownloadFileRange(threadIndex int, filePath string, offset int64, chunk *Chunk) error {
	s.mu.Lock()
	s.downloadRangeCalls++
	call := s.downloadRangeCalls
	s.rangeOffsets = append(s.rangeOffsets, offset)
	hook := s.onDownloadRange
	data, ok := s.files[filePath]
	s.mu.Unlock()

	if !ok {
		return fmt.Errorf("file not found: %s", filePath)
	}
	if hook != nil {
		return hook(call, filePath, offset, data, chunk)
	}
	if offset >= int64(len(data)) {
		return ErrRangeNotSatisfiable
	}
	_, err := chunk.Write(data[offset:])
	return err
}

func (s *mockResumeStorage) UploadFile(threadIndex int, filePath string, content []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	copied := make([]byte, len(content))
	copy(copied, content)
	s.files[filePath] = copied
	return nil
}

func (s *mockResumeStorage) IsCacheNeeded() bool         { return true }
func (s *mockResumeStorage) IsMoveFileImplemented() bool { return true }
func (s *mockResumeStorage) IsStrongConsistent() bool    { return true }
func (s *mockResumeStorage) IsFastListing() bool         { return false }
func (s *mockResumeStorage) EnableTestMode()             {}

func prepareEncryptedTestChunk(t *testing.T, storage *mockResumeStorage, payload []byte, isMetadata bool) (*Config, string, string) {
	t.Helper()
	config := CreateConfig()
	config.ChunkKey = bytes.Repeat([]byte{0x42}, 32)
	config.chunkPool = make(chan *Chunk, 16)

	chunk := CreateChunk(config, true)
	chunk.Reset(true)
	chunk.isMetadata = isMetadata
	chunk.Write(payload)
	chunkHash := chunk.GetHash()
	chunkID := chunk.GetID()

	if err := chunk.Encrypt(config.ChunkKey, chunkHash, isMetadata); err != nil {
		t.Fatalf("failed to encrypt test chunk: %v", err)
	}

	chunkPath, _, _, err := storage.FindChunk(0, chunkID, false, isMetadata)
	if err != nil {
		t.Fatalf("failed to compute chunk path: %v", err)
	}
	if err := storage.UploadFile(0, chunkPath, chunk.GetBytes()); err != nil {
		t.Fatalf("failed to store test chunk: %v", err)
	}
	return config, chunkHash, chunkID
}

func withFastRetryDelay(t *testing.T) {
	t.Helper()
	orig := downloadRetryDelay
	downloadRetryDelay = time.Millisecond
	t.Cleanup(func() {
		downloadRetryDelay = orig
	})
}

func TestChunkOperatorDownloadResumeMultiSegment(t *testing.T) {
	setTestingT(t)
	withFastRetryDelay(t)

	storage := newMockResumeStorage()
	payload := bytes.Repeat([]byte("duplicacy-resumable-download-test-payload-"), 2000)
	config, chunkHash, chunkID := prepareEncryptedTestChunk(t, storage, payload, false)

	// Simulate:
	// - DownloadFile sends first 25%, then drops with io.ErrUnexpectedEOF
	// - Resume #1 sends 25%..50%, then drops with ECONNRESET
	// - Resume #2 fails immediately with 0 bytes (stalled transient error) -> must NOT reset progress
	// - Resume #3 sends 50%..75%, then drops with unexpected EOF
	// - Resume #4 sends 75%..100% and succeeds
	storage.onDownload = func(call int, filePath string, data []byte, chunk *Chunk) error {
		part := len(data) / 4
		chunk.Write(data[:part])
		return io.ErrUnexpectedEOF
	}
	storage.onDownloadRange = func(call int, filePath string, offset int64, data []byte, chunk *Chunk) error {
		q1 := int64(len(data) / 4)
		q2 := int64(len(data) / 2)
		q3 := int64(len(data) * 3 / 4)
		switch call {
		case 1:
			if offset != q1 {
				t.Errorf("resume #1 offset = %d, want %d", offset, q1)
			}
			chunk.Write(data[offset:q2])
			return syscall.ECONNRESET
		case 2:
			if offset != q2 {
				t.Errorf("resume #2 offset = %d, want %d", offset, q2)
			}
			return fmt.Errorf("i/o timeout")
		case 3:
			if offset != q2 {
				t.Errorf("resume #3 offset = %d, want %d", offset, q2)
			}
			chunk.Write(data[offset:q3])
			return fmt.Errorf("unexpected EOF")
		case 4:
			if offset != q3 {
				t.Errorf("resume #4 offset = %d, want %d", offset, q3)
			}
			chunk.Write(data[offset:])
			return nil
		default:
			return fmt.Errorf("unexpected extra resume call %d", call)
		}
	}

	operator := CreateChunkOperator(config, storage, nil, false, false, 1, true)
	defer operator.Stop()

	got := operator.Download(chunkHash, 0, false)
	if got == nil || got.isBroken {
		t.Fatalf("expected chunk download to succeed via multi-segment resume, got broken=%v", got == nil || got.isBroken)
	}
	if got.GetID() != chunkID || !bytes.Equal(got.GetBytes(), payload) {
		t.Fatalf("downloaded chunk content mismatch")
	}
	if storage.downloadCalls != 1 {
		t.Errorf("expected DownloadFile to be called once without full restart, got %d", storage.downloadCalls)
	}
	if storage.downloadRangeCalls != 4 {
		t.Errorf("expected 4 DownloadFileRange calls, got %d", storage.downloadRangeCalls)
	}
}

func TestChunkOperatorDownloadResumeRangeNotSupportedFallback(t *testing.T) {
	setTestingT(t)
	withFastRetryDelay(t)

	storage := newMockResumeStorage()
	payload := bytes.Repeat([]byte("range-not-supported-fallback-"), 1000)
	config, chunkHash, chunkID := prepareEncryptedTestChunk(t, storage, payload, false)

	storage.onDownload = func(call int, filePath string, data []byte, chunk *Chunk) error {
		if call == 1 {
			chunk.Write(data[:len(data)/3])
			return io.ErrUnexpectedEOF
		}
		chunk.Write(data)
		return nil
	}
	storage.onDownloadRange = func(call int, filePath string, offset int64, data []byte, chunk *Chunk) error {
		return ErrRangeNotSupported
	}

	operator := CreateChunkOperator(config, storage, nil, false, false, 1, true)
	defer operator.Stop()

	got := operator.Download(chunkHash, 0, false)
	if got == nil || got.isBroken {
		t.Fatalf("expected fallback full retry to succeed")
	}
	if got.GetID() != chunkID || !bytes.Equal(got.GetBytes(), payload) {
		t.Fatalf("downloaded chunk content mismatch after fallback")
	}
	if storage.downloadCalls != 2 {
		t.Errorf("expected 2 DownloadFile calls (initial + fallback), got %d", storage.downloadCalls)
	}
	if storage.downloadRangeCalls != 1 {
		t.Errorf("expected 1 DownloadFileRange call before fallback, got %d", storage.downloadRangeCalls)
	}
}

func TestChunkOperatorDownloadResume416AfterFullBytesReceived(t *testing.T) {
	setTestingT(t)
	withFastRetryDelay(t)

	storage := newMockResumeStorage()
	payload := bytes.Repeat([]byte("trailing-eof-416-test-"), 1000)
	config, chunkHash, chunkID := prepareEncryptedTestChunk(t, storage, payload, false)

	storage.onDownload = func(call int, filePath string, data []byte, chunk *Chunk) error {
		// All encrypted bytes arrived, but a trailing EOF occurred before stream termination
		chunk.Write(data)
		return io.ErrUnexpectedEOF
	}
	storage.onDownloadRange = func(call int, filePath string, offset int64, data []byte, chunk *Chunk) error {
		if offset != int64(len(data)) {
			t.Errorf("expected resume offset %d, got %d", len(data), offset)
		}
		return ErrRangeNotSatisfiable
	}

	operator := CreateChunkOperator(config, storage, nil, false, false, 1, true)
	defer operator.Stop()

	got := operator.Download(chunkHash, 0, false)
	if got == nil || got.isBroken {
		t.Fatalf("expected chunk to verify and succeed after 416 without restarting")
	}
	if got.GetID() != chunkID || !bytes.Equal(got.GetBytes(), payload) {
		t.Fatalf("downloaded chunk content mismatch")
	}
	if storage.downloadCalls != 1 {
		t.Errorf("expected only 1 DownloadFile call, got %d", storage.downloadCalls)
	}
	if storage.downloadRangeCalls != 1 {
		t.Errorf("expected 1 DownloadFileRange call, got %d", storage.downloadRangeCalls)
	}
}

func TestChunkOperatorFindChunkTransientRetry(t *testing.T) {
	setTestingT(t)
	withFastRetryDelay(t)

	storage := newMockResumeStorage()
	payload := []byte("find-chunk-transient-retry-content")
	config, chunkHash, chunkID := prepareEncryptedTestChunk(t, storage, payload, false)

	// Reset call counter after prepareEncryptedTestChunk
	storage.getFileInfoCalls = 0
	storage.onGetFileInfo = func(call int, filePath string) error {
		if call <= 2 {
			return syscall.ECONNRESET
		}
		return nil
	}

	operator := CreateChunkOperator(config, storage, nil, false, false, 1, true)
	defer operator.Stop()

	got := operator.Download(chunkHash, 0, false)
	if got == nil || got.isBroken {
		t.Fatalf("expected FindChunk to retry transient network error and succeed")
	}
	if got.GetID() != chunkID || !bytes.Equal(got.GetBytes(), payload) {
		t.Fatalf("downloaded chunk mismatch")
	}
	if storage.getFileInfoCalls != 3 {
		t.Errorf("expected 3 GetFileInfo calls (2 transient failures + 1 success), got %d", storage.getFileInfoCalls)
	}
}

func TestChunkOperatorDataChunkCache(t *testing.T) {
	setTestingT(t)
	withFastRetryDelay(t)

	storage := newMockResumeStorage()
	dataPayload := bytes.Repeat([]byte("cached-data-chunk-"), 256)
	config, dataHash, dataID := prepareEncryptedTestChunk(t, storage, dataPayload, false)

	metaPayload := bytes.Repeat([]byte("cached-meta-chunk-"), 128)
	metaChunk := CreateChunk(config, true)
	metaChunk.Reset(true)
	metaChunk.isMetadata = true
	metaChunk.Write(metaPayload)
	metaHash := metaChunk.GetHash()
	metaID := metaChunk.GetID()
	if err := metaChunk.Encrypt(config.ChunkKey, metaHash, true); err != nil {
		t.Fatalf("failed to encrypt metadata chunk: %v", err)
	}
	metaPath, _, _, err := storage.FindChunk(0, metaID, false, true)
	if err != nil {
		t.Fatalf("failed to compute metadata path: %v", err)
	}
	storage.UploadFile(0, metaPath, metaChunk.GetBytes())

	cacheDir := t.TempDir()
	snapshotCache, err := CreateFileStorage(cacheDir, false, 1)
	if err != nil {
		t.Fatalf("failed to create snapshot cache: %v", err)
	}
	snapshotCache.SetDefaultNestingLevels([]int{1}, 1)
	if err := snapshotCache.CreateDirectory(0, "chunks"); err != nil {
		t.Fatalf("failed to create chunks cache dir: %v", err)
	}

	operator := CreateChunkOperator(config, storage, snapshotCache, false, false, 1, true)
	operator.EnableDataChunkCache()
	defer operator.Stop()

	// 1. First download populates local cache for both data and metadata chunks.
	got1 := operator.Download(dataHash, 0, false)
	if got1 == nil || got1.isBroken || !bytes.Equal(got1.GetBytes(), dataPayload) {
		t.Fatalf("initial data chunk download failed")
	}
	gotMeta1 := operator.Download(metaHash, 0, true)
	if gotMeta1 == nil || gotMeta1.isBroken || !bytes.Equal(gotMeta1.GetBytes(), metaPayload) {
		t.Fatalf("initial metadata chunk download failed")
	}
	if storage.downloadCalls != 2 {
		t.Fatalf("expected 2 remote downloads, got %d", storage.downloadCalls)
	}

	// Reset progress counter to check cache-hit accounting cleanly.
	atomic.StoreInt64(&operator.downloadedChunkSize, 0)

	// 2. Metadata cache hit must NOT inflate downloadedChunkSize.
	gotMeta2 := operator.Download(metaHash, 0, true)
	if gotMeta2 == nil || gotMeta2.isBroken || !bytes.Equal(gotMeta2.GetBytes(), metaPayload) {
		t.Fatalf("cached metadata chunk load failed")
	}
	if atomic.LoadInt64(&operator.downloadedChunkSize) != 0 {
		t.Errorf("expected downloadedChunkSize=0 after cached metadata hit, got %d", atomic.LoadInt64(&operator.downloadedChunkSize))
	}

	// 3. Data chunk cache hit should NOT hit remote storage and MUST advance downloadedChunkSize.
	got2 := operator.Download(dataHash, 0, false)
	if got2 == nil || got2.isBroken || !bytes.Equal(got2.GetBytes(), dataPayload) {
		t.Fatalf("cached data chunk load failed")
	}
	if storage.downloadCalls != 2 {
		t.Errorf("expected no new remote downloads on cache hit, got %d", storage.downloadCalls)
	}
	if atomic.LoadInt64(&operator.downloadedChunkSize) != int64(len(dataPayload)) {
		t.Errorf("expected downloadedChunkSize=%d, got %d", len(dataPayload), atomic.LoadInt64(&operator.downloadedChunkSize))
	}

	// 4. Corrupted cache file should be discarded and transparently re-downloaded from storage.
	cachedPath, exist, _, err := snapshotCache.FindChunk(0, dataID, false, false)
	if err != nil || !exist {
		t.Fatalf("expected data chunk to exist in cache (exist=%v, err=%v)", exist, err)
	}
	if err := os.WriteFile(path.Join(cacheDir, cachedPath), []byte("corrupted-cache-bytes"), 0644); err != nil {
		t.Fatalf("failed to corrupt cache file: %v", err)
	}

	got3 := operator.Download(dataHash, 0, false)
	if got3 == nil || got3.isBroken || !bytes.Equal(got3.GetBytes(), dataPayload) {
		t.Fatalf("expected recovery from corrupted cache file")
	}
	if storage.downloadCalls != 3 {
		t.Errorf("expected remote re-download after cache corruption, got %d calls", storage.downloadCalls)
	}
}

func TestFileStorageDownloadRange(t *testing.T) {
	dir := t.TempDir()
	storage, err := CreateFileStorage(dir, false, 1)
	if err != nil {
		t.Fatalf("CreateFileStorage failed: %v", err)
	}

	content := []byte("0123456789abcdefghijklmnopqrstuvwxyz")
	if err := storage.UploadFile(0, "testchunk", content); err != nil {
		t.Fatalf("UploadFile failed: %v", err)
	}

	config := CreateConfig()
	chunk := CreateChunk(config, true)
	chunk.Reset(false)
	chunk.Write(content[:10])

	if err := storage.DownloadFileRange(0, "testchunk", 10, chunk); err != nil {
		t.Fatalf("DownloadFileRange failed: %v", err)
	}
	if !bytes.Equal(chunk.GetBytes(), content) {
		t.Fatalf("got %q, want %q", chunk.GetBytes(), content)
	}
}

func TestWebDAVStorageDownloadRangeAndRedirects(t *testing.T) {
	setTestingT(t)

	content := []byte("0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ")
	ignoreRange := false

	var serverURL string
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case "PROPFIND":
			if r.URL.Path == "/root/dir301" {
				w.Header().Set("Location", "/root/dir301/")
				w.WriteHeader(http.StatusMovedPermanently)
				return
			}
			w.WriteHeader(http.StatusMultiStatus)
			fmt.Fprintf(w, `<?xml version="1.0" encoding="utf-8"?><D:multistatus xmlns:D="DAV:"><D:response><D:href>%s</D:href><D:propstat><D:prop><D:resourcetype><D:collection/></D:resourcetype></D:prop></D:propstat></D:response></D:multistatus>`, r.URL.Path)
		case "MKCOL":
			w.WriteHeader(http.StatusCreated)
		case "GET":
			if r.URL.Path == "/root/redirect302" {
				http.Redirect(w, r, serverURL+"/root/file", http.StatusFound)
				return
			}
			if r.URL.Path == "/root/file" {
				rangeHdr := r.Header.Get("Range")
				if rangeHdr != "" && !ignoreRange {
					offsetStr := strings.TrimSuffix(strings.TrimPrefix(rangeHdr, "bytes="), "-")
					offset, err := strconv.Atoi(offsetStr)
					if err != nil || offset < 0 || offset >= len(content) {
						w.WriteHeader(http.StatusRequestedRangeNotSatisfiable)
						return
					}
					w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", offset, len(content)-1, len(content)))
					w.WriteHeader(http.StatusPartialContent)
					w.Write(content[offset:])
					return
				}
				w.WriteHeader(http.StatusOK)
				w.Write(content)
				return
			}
			w.WriteHeader(http.StatusNotFound)
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	}))
	defer ts.Close()
	serverURL = ts.URL

	u, err := url.Parse(ts.URL)
	if err != nil {
		t.Fatalf("parse url: %v", err)
	}
	port, _ := strconv.Atoi(u.Port())
	storage, err := CreateWebDAVStorage(u.Hostname(), port, "user", "pass", "root", true, 1)
	if err != nil {
		t.Fatalf("CreateWebDAVStorage failed: %v", err)
	}

	// 1. 301 Moved Permanently must NOT be followed so directory detection keeps working.
	exist, isDir, _, err := storage.GetFileInfo(0, "dir301")
	if err != nil || !exist || !isDir {
		t.Fatalf("expected 301 directory detection (exist=true, isDir=true, err=nil), got exist=%v isDir=%v err=%v", exist, isDir, err)
	}

	// 2. 302 redirect (used by aliyunpan) must still be followed for GET and ranged GET.
	config := CreateConfig()
	chunk := CreateChunk(config, true)
	chunk.Reset(false)
	chunk.Write(content[:10])
	if err := storage.DownloadFileRange(0, "redirect302", 10, chunk); err != nil {
		t.Fatalf("DownloadFileRange across 302 failed: %v", err)
	}
	if !bytes.Equal(chunk.GetBytes(), content) {
		t.Fatalf("ranged download across 302 got %q, want %q", chunk.GetBytes(), content)
	}

	// 3. HTTP 416 must return ErrRangeNotSatisfiable immediately.
	chunk.Reset(false)
	err = storage.DownloadFileRange(0, "file", int64(len(content)), chunk)
	if !errors.Is(err, ErrRangeNotSatisfiable) {
		t.Fatalf("expected ErrRangeNotSatisfiable on 416, got %v", err)
	}

	// 4. Server returning 200 OK instead of 206 must return ErrRangeNotSupported without appending.
	ignoreRange = true
	chunk.Reset(false)
	chunk.Write(content[:10])
	err = storage.DownloadFileRange(0, "file", 10, chunk)
	if !errors.Is(err, ErrRangeNotSupported) {
		t.Fatalf("expected ErrRangeNotSupported when server returns 200, got %v", err)
	}
	if !bytes.Equal(chunk.GetBytes(), content[:10]) {
		t.Fatalf("chunk was modified when server ignored Range: got %q", chunk.GetBytes())
	}

	// 5. Verify aliyundrive 302 CheckRedirect header rewriting is preserved.
	req, _ := http.NewRequest("GET", "https://cn-beijing-data.aliyundrive.net/file", nil)
	req.Header.Set("Authorization", "Basic secret")
	prev, _ := http.NewRequest("GET", "http://example.com/dav/file", nil)
	req.Response = &http.Response{StatusCode: http.StatusFound}
	if err := storage.client.CheckRedirect(req, []*http.Request{prev}); err != nil {
		t.Fatalf("expected CheckRedirect to follow 302 for aliyundrive, got %v", err)
	}
	if req.Header.Get("Referer") != "https://www.aliyundrive.com/" {
		t.Errorf("expected aliyundrive Referer header, got %q", req.Header.Get("Referer"))
	}
	if req.Header.Get("Authorization") != "" {
		t.Errorf("expected Authorization header to be removed for aliyundrive, got %q", req.Header.Get("Authorization"))
	}
}

func TestB2ClientDownloadRange(t *testing.T) {
	setTestingT(t)

	content := []byte("backblaze-b2-range-content")
	var lastRangeHeader string
	mode := "normal"

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		lastRangeHeader = r.Header.Get("Range")
		if strings.HasSuffix(r.URL.Path, "/empty") {
			if lastRangeHeader != "" {
				w.WriteHeader(http.StatusRequestedRangeNotSatisfiable)
				return
			}
			w.WriteHeader(http.StatusOK)
			return
		}
		switch mode {
		case "ignore-range":
			w.WriteHeader(http.StatusOK)
			w.Write(content)
		case "416":
			w.WriteHeader(http.StatusRequestedRangeNotSatisfiable)
		default:
			if lastRangeHeader != "" {
				offsetStr := strings.TrimSuffix(strings.TrimPrefix(lastRangeHeader, "bytes="), "-")
				offset, _ := strconv.Atoi(offsetStr)
				w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", offset, len(content)-1, len(content)))
				w.WriteHeader(http.StatusPartialContent)
				w.Write(content[offset:])
				return
			}
			w.WriteHeader(http.StatusOK)
			w.Write(content)
		}
	}))
	defer ts.Close()

	client := NewB2Client("id", "key", ts.URL, "", 1)
	client.HTTPClient = ts.Client()
	client.APIURL = ts.URL
	client.BucketName = "bucket"
	client.AuthorizationToken = "token"
	client.IsAuthorized = true

	// 1. DownloadFile on empty file must NOT send Range header (avoids 416).
	rc, _, err := client.DownloadFile(0, "empty")
	if err != nil {
		t.Fatalf("DownloadFile on empty file failed: %v", err)
	}
	rc.Close()
	if lastRangeHeader != "" {
		t.Errorf("expected no Range header for DownloadFile, got %q", lastRangeHeader)
	}

	// 2. Ranged download (206) succeeds.
	rc, _, err = client.DownloadFileRange(0, "chunk1", 10)
	if err != nil {
		t.Fatalf("DownloadFileRange failed: %v", err)
	}
	got, _ := io.ReadAll(rc)
	rc.Close()
	if !bytes.Equal(got, content[10:]) {
		t.Fatalf("got %q, want %q", got, content[10:])
	}

	// 3. Server returning 200 OK instead of 206 -> ErrRangeNotSupported.
	mode = "ignore-range"
	_, _, err = client.DownloadFileRange(0, "chunk1", 10)
	if !errors.Is(err, ErrRangeNotSupported) {
		t.Fatalf("expected ErrRangeNotSupported, got %v", err)
	}

	// 4. Server returning 416 -> ErrRangeNotSatisfiable immediately.
	mode = "416"
	_, _, err = client.DownloadFileRange(0, "chunk1", int64(len(content)))
	if !errors.Is(err, ErrRangeNotSatisfiable) {
		t.Fatalf("expected ErrRangeNotSatisfiable, got %v", err)
	}
}

func TestOneDriveClientDownloadRange(t *testing.T) {
	setTestingT(t)

	content := []byte("onedrive-range-content-test")
	mode := "normal"

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rangeHdr := r.Header.Get("Range")
		switch mode {
		case "ignore-range":
			w.WriteHeader(http.StatusOK)
			w.Write(content)
		case "416":
			w.WriteHeader(http.StatusRequestedRangeNotSatisfiable)
		default:
			if rangeHdr != "" {
				offsetStr := strings.TrimSuffix(strings.TrimPrefix(rangeHdr, "bytes="), "-")
				offset, _ := strconv.Atoi(offsetStr)
				w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", offset, len(content)-1, len(content)))
				w.WriteHeader(http.StatusPartialContent)
				w.Write(content[offset:])
				return
			}
			w.WriteHeader(http.StatusOK)
			w.Write(content)
		}
	}))
	defer ts.Close()

	client := &OneDriveClient{
		HTTPClient: ts.Client(),
		Token:      &oauth2.Token{AccessToken: "test-token"},
		TokenLock:  &sync.Mutex{},
		APIURL:     ts.URL,
	}

	// 1. 206 Partial Content succeeds.
	rc, _, err := client.DownloadFileRange("chunks/abc", 9)
	if err != nil {
		t.Fatalf("DownloadFileRange failed: %v", err)
	}
	got, _ := io.ReadAll(rc)
	rc.Close()
	if !bytes.Equal(got, content[9:]) {
		t.Fatalf("got %q, want %q", got, content[9:])
	}

	// 2. 200 OK instead of 206 -> ErrRangeNotSupported.
	mode = "ignore-range"
	_, _, err = client.DownloadFileRange("chunks/abc", 9)
	if !errors.Is(err, ErrRangeNotSupported) {
		t.Fatalf("expected ErrRangeNotSupported, got %v", err)
	}

	// 3. 416 -> ErrRangeNotSatisfiable immediately (no 12x retry loop).
	mode = "416"
	_, _, err = client.DownloadFileRange("chunks/abc", int64(len(content)))
	if !errors.Is(err, ErrRangeNotSatisfiable) {
		t.Fatalf("expected ErrRangeNotSatisfiable, got %v", err)
	}
}

type capturedLogEntry struct {
	level   int
	logID   string
	message string
}

func captureLogs(t *testing.T, fn func()) []capturedLogEntry {
	t.Helper()
	var mu sync.Mutex
	var entries []capturedLogEntry
	origLogFunc := LogFunction
	origLevel := loggingLevel
	SetLoggingLevel(INFO)
	LogFunction = func(level int, logID string, message string) {
		mu.Lock()
		entries = append(entries, capturedLogEntry{level: level, logID: logID, message: message})
		mu.Unlock()
		if level > WARN {
			panic(Exception{Level: level, LogID: logID, Message: message})
		}
	}
	defer func() {
		LogFunction = origLogFunc
		SetLoggingLevel(origLevel)
	}()
	fn()
	return entries
}

func writeDeterministicFile(t *testing.T, filePath string, size int, seed uint64) {
	t.Helper()
	data := make([]byte, size)
	state := seed*6364136223846793005 + 1442695040888963407
	for i := range data {
		state = state*6364136223846793005 + 1442695040888963407
		data[i] = byte(state >> 56)
	}
	if err := os.WriteFile(filePath, data, 0644); err != nil {
		t.Fatalf("failed to write %s: %v", filePath, err)
	}
}

func setupRestoreResumeTestEnv(t *testing.T, files []struct {
	name string
	size int
}, fixedChunkSize bool) (string, string, string, *FileStorage) {
	t.Helper()
	baseDir := t.TempDir()
	srcRepo := path.Join(baseDir, "src_repo")
	dstRepo := path.Join(baseDir, "dst_repo")
	storageDir := path.Join(baseDir, "storage")
	os.MkdirAll(path.Join(srcRepo, ".duplicacy"), 0700)
	os.MkdirAll(path.Join(dstRepo, ".duplicacy"), 0700)
	os.MkdirAll(storageDir, 0700)

	for idx, f := range files {
		full := path.Join(srcRepo, f.name)
		os.MkdirAll(path.Dir(full), 0700)
		writeDeterministicFile(t, full, f.size, uint64(idx+1))
	}

	storage, err := CreateFileStorage(storageDir, false, 1)
	if err != nil {
		t.Fatalf("CreateFileStorage failed: %v", err)
	}
	for _, dir := range []string{"chunks", "snapshots"} {
		if err := storage.CreateDirectory(0, dir); err != nil {
			t.Fatalf("CreateDirectory %s failed: %v", dir, err)
		}
	}
	if fixedChunkSize {
		if !ConfigStorage(storage, 16384, 100, 64*1024, 64*1024, 64*1024, "", nil, false, "", 0, 0) {
			t.Fatalf("ConfigStorage (fixed) failed")
		}
	} else {
		if !ConfigStorage(storage, 16384, 100, 64*1024, 256*1024, 16*1024, "", nil, false, "", 0, 0) {
			t.Fatalf("ConfigStorage (variable) failed")
		}
	}

	SetDuplicacyPreferencePath(path.Join(srcRepo, ".duplicacy"))
	bm := CreateBackupManager("resume-test", storage, srcRepo, "", "", "", false)
	bm.SetupSnapshotCache("default")
	if !bm.Backup(srcRepo, true, 1, "init", false, false, 0, false, 1024, 1024) {
		t.Fatalf("Backup failed")
	}

	return srcRepo, dstRepo, storageDir, storage
}

var (
	reDownloadedProgress = regexp.MustCompile(`^Downloaded chunk (\d+)/(\d+) size (\d+), .* ([0-9.]+)%$`)
	reCachedProgress     = regexp.MustCompile(`^Cached chunk (\d+)/(\d+) size (\d+), ([0-9.]+)%$`)
)

func TestRestoreResumeProgressWithSkippedFilesAndChunkCache(t *testing.T) {
	setTestingT(t)

	// Variable chunking packs file1, file2, file3 continuously so file1 and file2 share a boundary chunk.
	files := []struct {
		name string
		size int
	}{
		{"file1", 400 * 1024},
		{"file2", 400 * 1024},
		{"file3", 400 * 1024},
	}
	srcRepo, dstRepo, _, storage := setupRestoreResumeTestEnv(t, files, false)

	SetDuplicacyPreferencePath(path.Join(dstRepo, ".duplicacy"))
	bm := CreateBackupManager("resume-test", storage, dstRepo, "", "", "", false)
	bm.SetupSnapshotCache("default")
	bm.SetDataChunkCaching(true)

	// First run: restore everything to populate files and local chunk cache.
	firstLogs := captureLogs(t, func() {
		failed := bm.Restore(dstRepo, 1, true, true, 1, true, false, false, true, nil, false)
		if failed != 0 {
			t.Fatalf("initial restore failed with %d errors", failed)
		}
	})

	totalChunks := 0
	for _, entry := range firstLogs {
		if entry.logID == "DOWNLOAD_PROGRESS" {
			if m := reDownloadedProgress.FindStringSubmatch(entry.message); m != nil {
				totalChunks, _ = strconv.Atoi(m[2])
			}
		}
	}
	if totalChunks < 10 {
		t.Fatalf("expected >= 10 total chunks in snapshot, got %d", totalChunks)
	}

	// Simulate an interrupted restore right after file1 finished:
	// - file1 stays intact on disk (will be skipped by quickMode)
	// - file2 and file3 are removed from disk
	// - keep ONLY file1's chunks (including the boundary chunk shared with file2) in the local cache,
	//   deleting later data chunks from the local cache so file2's shared boundary chunk hits cache
	//   and the following chunks must be downloaded from remote storage.
	// Previously this caused file2 to be re-indexed starting from 0, silently loading the shared
	// chunk (index 0) from cache and logging "Downloaded chunk 2 ... 2.x%".
	os.Remove(path.Join(dstRepo, "file2"))
	os.Remove(path.Join(dstRepo, "file3"))

	snap := bm.SnapshotManager.DownloadSnapshot("resume-test", 1)
	bm.SnapshotManager.DownloadSnapshotSequences(snap)
	var file1EndChunk, file2StartChunk int
	metaOp := CreateChunkOperator(bm.config, storage, bm.snapshotCache, false, false, 1, false)
	snap.ListRemoteFiles(bm.config, metaOp, func(e *Entry) bool {
		if e.Path == "file1" {
			file1EndChunk = e.EndChunk
		} else if e.Path == "file2" {
			file2StartChunk = e.StartChunk
		}
		return true
	})
	metaOp.Stop()

	if file1EndChunk != file2StartChunk {
		t.Fatalf("expected file1 and file2 to share a boundary chunk, got file1.EndChunk=%d file2.StartChunk=%d",
			file1EndChunk, file2StartChunk)
	}
	for i := file1EndChunk + 1; i < len(snap.ChunkHashes); i++ {
		chunkID := bm.config.GetChunkIDFromHash(snap.ChunkHashes[i])
		if cachedPath, exist, _, err := bm.snapshotCache.FindChunk(0, chunkID, false, false); err == nil && exist {
			bm.snapshotCache.DeleteFile(0, cachedPath)
		}
	}

	// Second run: restart restore from breakpoint.
	resumeLogs := captureLogs(t, func() {
		failed := bm.Restore(dstRepo, 1, true, true, 1, true, false, false, true, nil, false)
		if failed != 0 {
			t.Fatalf("resumed restore failed with %d errors", failed)
		}
	})

	sawResumeLog := false
	firstCachedIdx := -1
	firstDownloadedIdx := -1
	firstDownloadedPct := 0.0
	lastDownloadedIdx := -1
	lastDownloadedPct := 0.0

	for _, entry := range resumeLogs {
		if entry.logID == "RESTORE_RESUME" {
			sawResumeLog = true
		}
		if entry.logID == "DOWNLOAD_PROGRESS" {
			if m := reCachedProgress.FindStringSubmatch(entry.message); m != nil {
				idx, _ := strconv.Atoi(m[1])
				tot, _ := strconv.Atoi(m[2])
				if tot != totalChunks {
					t.Errorf("cached progress totalChunks = %d, want %d", tot, totalChunks)
				}
				if firstCachedIdx == -1 {
					firstCachedIdx = idx
				}
			}
			if m := reDownloadedProgress.FindStringSubmatch(entry.message); m != nil {
				idx, _ := strconv.Atoi(m[1])
				tot, _ := strconv.Atoi(m[2])
				pct, _ := strconv.ParseFloat(m[4], 64)
				if tot != totalChunks {
					t.Errorf("download progress totalChunks = %d, want %d", tot, totalChunks)
				}
				if firstDownloadedIdx == -1 {
					firstDownloadedIdx = idx
					firstDownloadedPct = pct
				}
				lastDownloadedIdx = idx
				lastDownloadedPct = pct
			}
		}
	}

	if !sawResumeLog {
		t.Errorf("expected RESTORE_RESUME log message when resuming with skipped files")
	}
	expectedSharedChunk := file1EndChunk + 1 // 1-based chunk index of shared boundary chunk
	if firstCachedIdx != expectedSharedChunk {
		t.Errorf("expected first cached chunk to be %d/%d, got %d", expectedSharedChunk, totalChunks, firstCachedIdx)
	}
	expectedFirstDownload := expectedSharedChunk + 1
	if firstDownloadedIdx != expectedFirstDownload {
		t.Errorf("expected first downloaded chunk to be %d/%d (not 2!), got %d", expectedFirstDownload, totalChunks, firstDownloadedIdx)
	}
	// file1 is ~33% of total size plus 1 new chunk -> percentage must reflect true progress (> 33%), not ~5%.
	if firstDownloadedPct < 33.0 {
		t.Errorf("expected first downloaded chunk percentage >= 33%%, got %.1f%%", firstDownloadedPct)
	}
	if lastDownloadedIdx != totalChunks || lastDownloadedPct != 100.0 {
		t.Errorf("expected final progress %d/%d at 100.0%%, got %d/%d at %.1f%%", totalChunks, totalChunks, lastDownloadedIdx, totalChunks, lastDownloadedPct)
	}

	for _, f := range files {
		if getFileHash(path.Join(srcRepo, f.name)) != getFileHash(path.Join(dstRepo, f.name)) {
			t.Errorf("restored file %s hash mismatch", f.name)
		}
	}
}

func TestRestoreResumeProgressInPlacePartialFile(t *testing.T) {
	setTestingT(t)

	// Single 640KB file -> 10 fixed 64KB chunks.
	files := []struct {
		name string
		size int
	}{
		{"bigfile", 10 * 64 * 1024},
	}
	srcRepo, dstRepo, _, storage := setupRestoreResumeTestEnv(t, files, true)

	SetDuplicacyPreferencePath(path.Join(dstRepo, ".duplicacy"))
	bm := CreateBackupManager("resume-test", storage, dstRepo, "", "", "", false)
	bm.SetupSnapshotCache("default")
	// Chunk cache disabled: test pure in-place local disk resume.
	bm.SetDataChunkCaching(false)

	// Pre-populate dstRepo/bigfile with the first 4 chunks (256KB) to simulate an interrupted restore.
	srcBytes, err := os.ReadFile(path.Join(srcRepo, "bigfile"))
	if err != nil {
		t.Fatalf("read src bigfile: %v", err)
	}
	if err := os.WriteFile(path.Join(dstRepo, "bigfile"), srcBytes[:4*64*1024], 0644); err != nil {
		t.Fatalf("write partial bigfile: %v", err)
	}

	logs := captureLogs(t, func() {
		failed := bm.Restore(dstRepo, 1, true, true, 1, true, false, false, true, nil, false)
		if failed != 0 {
			t.Fatalf("in-place resumed restore failed with %d errors", failed)
		}
	})

	sawResumeLog := false
	firstIdx := -1
	firstPct := 0.0
	lastIdx := -1
	lastPct := 0.0

	for _, entry := range logs {
		if entry.logID == "RESTORE_RESUME" && strings.Contains(entry.message, "4/10 chunks") {
			sawResumeLog = true
		}
		if entry.logID == "DOWNLOAD_PROGRESS" {
			if m := reDownloadedProgress.FindStringSubmatch(entry.message); m != nil {
				idx, _ := strconv.Atoi(m[1])
				tot, _ := strconv.Atoi(m[2])
				pct, _ := strconv.ParseFloat(m[4], 64)
				if tot != 10 {
					t.Errorf("totalChunks = %d, want 10", tot)
				}
				if firstIdx == -1 {
					firstIdx = idx
					firstPct = pct
				}
				lastIdx = idx
				lastPct = pct
			}
		}
	}

	if !sawResumeLog {
		t.Errorf("expected RESTORE_RESUME log mentioning 4/10 chunks already exist locally")
	}
	if firstIdx != 5 || firstPct != 50.0 {
		t.Errorf("expected first downloaded chunk 5/10 at 50.0%%, got %d/10 at %.1f%%", firstIdx, firstPct)
	}
	if lastIdx != 10 || lastPct != 100.0 {
		t.Errorf("expected final downloaded chunk 10/10 at 100.0%%, got %d/10 at %.1f%%", lastIdx, lastPct)
	}
	if getFileHash(path.Join(srcRepo, "bigfile")) != getFileHash(path.Join(dstRepo, "bigfile")) {
		t.Errorf("restored bigfile hash mismatch")
	}
}

func TestRestoreResumeProgressHashModeSkippedFile(t *testing.T) {
	setTestingT(t)

	// Two chunk-aligned 320KB files (5 chunks each = 10 chunks total).
	files := []struct {
		name string
		size int
	}{
		{"a_file1", 5 * 64 * 1024},
		{"b_file2", 5 * 64 * 1024},
	}
	srcRepo, dstRepo, _, storage := setupRestoreResumeTestEnv(t, files, true)

	SetDuplicacyPreferencePath(path.Join(dstRepo, ".duplicacy"))
	bm := CreateBackupManager("resume-test", storage, dstRepo, "", "", "", false)
	bm.SetupSnapshotCache("default")
	bm.SetDataChunkCaching(false)

	// Restore full snapshot once, then delete b_file2 while keeping a_file1.
	if failed := bm.Restore(dstRepo, 1, true, true, 1, true, false, false, false, nil, false); failed != 0 {
		t.Fatalf("initial restore failed: %d", failed)
	}
	os.Remove(path.Join(dstRepo, "b_file2"))

	// Resume in -hash mode (quickMode=false): a_file1 is skipped by hash inside RestoreFile.
	logs := captureLogs(t, func() {
		failed := bm.Restore(dstRepo, 1, true, false, 1, true, false, false, true, nil, false)
		if failed != 0 {
			t.Fatalf("hash-mode resumed restore failed: %d", failed)
		}
	})

	firstIdx := -1
	firstPct := 0.0
	lastIdx := -1
	lastPct := 0.0
	for _, entry := range logs {
		if entry.logID == "DOWNLOAD_PROGRESS" {
			if m := reDownloadedProgress.FindStringSubmatch(entry.message); m != nil {
				idx, _ := strconv.Atoi(m[1])
				tot, _ := strconv.Atoi(m[2])
				pct, _ := strconv.ParseFloat(m[4], 64)
				if tot != 10 {
					t.Errorf("totalChunks = %d, want 10", tot)
				}
				if firstIdx == -1 {
					firstIdx = idx
					firstPct = pct
				}
				lastIdx = idx
				lastPct = pct
			}
		}
	}

	if firstIdx != 6 || firstPct != 60.0 {
		t.Errorf("expected first downloaded chunk 6/10 at 60.0%%, got %d/10 at %.1f%%", firstIdx, firstPct)
	}
	if lastIdx != 10 || lastPct != 100.0 {
		t.Errorf("expected final downloaded chunk 10/10 at 100.0%%, got %d/10 at %.1f%%", lastIdx, lastPct)
	}
	for _, f := range files {
		if getFileHash(path.Join(srcRepo, f.name)) != getFileHash(path.Join(dstRepo, f.name)) {
			t.Errorf("restored file %s hash mismatch", f.name)
		}
	}
}

func TestRestoreResumeMultiThreadTrailingSkippedFilesNoDeadlock(t *testing.T) {
	setTestingT(t)

	// file1 is chunk-aligned or variable; file2 and file3 share a boundary chunk so AddFiles
	// marks that shared chunk as needed=true. Deleting only file1 leaves trailing skipped files
	// whose shared chunk must not trigger a deadlock under threads > 1 in either quickMode or -hash mode.
	files := []struct {
		name string
		size int
	}{
		{"a_file1", 200 * 1024},
		{"b_file2", 30 * 1024},
		{"c_file3", 200 * 1024},
	}
	srcRepo, dstRepo, _, storage := setupRestoreResumeTestEnv(t, files, false)

	SetDuplicacyPreferencePath(path.Join(dstRepo, ".duplicacy"))
	bm := CreateBackupManager("resume-test", storage, dstRepo, "", "", "", false)
	bm.SetupSnapshotCache("default")
	bm.SetDataChunkCaching(true)

	// Initial full restore
	if failed := bm.Restore(dstRepo, 1, true, true, 4, true, false, false, false, nil, false); failed != 0 {
		t.Fatalf("initial restore failed: %d", failed)
	}

	// Case 1: quickMode=true with threads=4, only a_file1 deleted (trailing b_file2 & c_file3 skipped).
	os.Remove(path.Join(dstRepo, "a_file1"))
	done := make(chan int, 1)
	go func() {
		done <- bm.Restore(dstRepo, 1, true, true, 4, true, false, false, true, nil, false)
	}()
	select {
	case failed := <-done:
		if failed != 0 {
			t.Fatalf("quickMode multi-thread resume failed: %d", failed)
		}
	case <-time.After(10 * time.Second):
		t.Fatalf("deadlock detected in quickMode multi-thread restore with trailing skipped files")
	}

	// Case 2: quickMode=false (-hash) with threads=4, only a_file1 deleted.
	os.Remove(path.Join(dstRepo, "a_file1"))
	done2 := make(chan int, 1)
	go func() {
		done2 <- bm.Restore(dstRepo, 1, true, false, 4, true, false, false, true, nil, false)
	}()
	select {
	case failed := <-done2:
		if failed != 0 {
			t.Fatalf("hashMode multi-thread resume failed: %d", failed)
		}
	case <-time.After(10 * time.Second):
		t.Fatalf("deadlock detected in hashMode multi-thread restore with trailing skipped files")
	}

	// Verify all files (including skipped ones) are present and match original hashes.
	for _, f := range files {
		if getFileHash(path.Join(srcRepo, f.name)) != getFileHash(path.Join(dstRepo, f.name)) {
			t.Errorf("restored file %s hash mismatch", f.name)
		}
	}
}

func TestWebDAVMoveFileChecksDestinationFirst(t *testing.T) {
	setTestingT(t)

	var mu sync.Mutex
	files := map[string][]byte{
		"/root/chunks/fd/chunk1":     []byte("data1"),
		"/root/chunks/fd/chunk1.fsl": []byte("data1"),
		"/root/chunks/fd/chunk2":     []byte("data2"),
		"/root/chunks/fd/chunk3":     []byte("data3"),
	}
	dirs := map[string]bool{
		"/root":           true,
		"/root/":          true,
		"/root/snapshots": true,
		"/root/chunks":    true,
		"/root/chunks/fd": true,
	}

	var moveCalls int32
	var deleteCalls int32

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()

		switch r.Method {
		case "PROPFIND":
			cleanPath := strings.TrimSuffix(r.URL.Path, "/")
			if cleanPath == "" {
				cleanPath = "/"
			}
			if dirs[r.URL.Path] || dirs[cleanPath] {
				w.WriteHeader(http.StatusMultiStatus)
				fmt.Fprintf(w, `<?xml version="1.0" encoding="utf-8"?><D:multistatus xmlns:D="DAV:"><D:response><D:href>%s</D:href><D:propstat><D:prop><D:resourcetype><D:collection/></D:resourcetype></D:prop></D:propstat></D:response></D:multistatus>`, r.URL.Path)
				return
			}
			if data, ok := files[r.URL.Path]; ok {
				w.WriteHeader(http.StatusMultiStatus)
				fmt.Fprintf(w, `<?xml version="1.0" encoding="utf-8"?><D:multistatus xmlns:D="DAV:"><D:response><D:href>%s</D:href><D:propstat><D:prop><D:getcontentlength>%d</D:getcontentlength><D:resourcetype/></D:prop></D:propstat></D:response></D:multistatus>`, r.URL.Path, len(data))
				return
			}
			w.WriteHeader(http.StatusNotFound)
		case "MKCOL":
			dirs[strings.TrimSuffix(r.URL.Path, "/")] = true
			w.WriteHeader(http.StatusCreated)
		case "DELETE":
			atomic.AddInt32(&deleteCalls, 1)
			if _, ok := files[r.URL.Path]; !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			delete(files, r.URL.Path)
			w.WriteHeader(http.StatusNoContent)
		case "MOVE":
			atomic.AddInt32(&moveCalls, 1)
			destURL, err := url.Parse(r.Header.Get("Destination"))
			if err != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			data, ok := files[r.URL.Path]
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			if r.URL.Path == "/root/chunks/fd/chunk2" {
				// Simulate OpenList creating destination on cloud drive then returning 500.
				files[destURL.Path] = data
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			files[destURL.Path] = data
			delete(files, r.URL.Path)
			w.WriteHeader(http.StatusCreated)
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	}))
	defer ts.Close()

	u, err := url.Parse(ts.URL)
	if err != nil {
		t.Fatalf("parse url: %v", err)
	}
	port, _ := strconv.Atoi(u.Port())
	storage, err := CreateWebDAVStorage(u.Hostname(), port, "user", "pass", "root", true, 1)
	if err != nil {
		t.Fatalf("CreateWebDAVStorage failed: %v", err)
	}

	// Case 1: Target .fsl already exists -> must NOT send MOVE or DELETE, leaving source untouched.
	if err := storage.MoveFile(0, "chunks/fd/chunk1", "chunks/fd/chunk1.fsl"); err != nil {
		t.Fatalf("MoveFile with existing target failed: %v", err)
	}
	if got := atomic.LoadInt32(&moveCalls); got != 0 {
		t.Fatalf("expected 0 MOVE requests when target .fsl exists, got %d", got)
	}
	if got := atomic.LoadInt32(&deleteCalls); got != 0 {
		t.Fatalf("expected 0 DELETE requests when target .fsl exists, got %d", got)
	}
	mu.Lock()
	_, srcExists := files["/root/chunks/fd/chunk1"]
	_, dstExists := files["/root/chunks/fd/chunk1.fsl"]
	mu.Unlock()
	if !srcExists || !dstExists {
		t.Fatalf("expected both source and target preserved, got srcExists=%v dstExists=%v", srcExists, dstExists)
	}

	// Case 2: MOVE returns 500 after destination .fsl was created -> stops retrying without deleting source.
	if err := storage.MoveFile(0, "chunks/fd/chunk2", "chunks/fd/chunk2.fsl"); err != nil {
		t.Fatalf("MoveFile with 500-after-create failed: %v", err)
	}
	if got := atomic.LoadInt32(&moveCalls); got != 1 {
		t.Fatalf("expected exactly 1 MOVE attempt when destination appears after 500, got %d", got)
	}
	if got := atomic.LoadInt32(&deleteCalls); got != 0 {
		t.Fatalf("expected 0 DELETE requests on 500-after-create, got %d", got)
	}
	mu.Lock()
	_, src2Exists := files["/root/chunks/fd/chunk2"]
	_, dst2Exists := files["/root/chunks/fd/chunk2.fsl"]
	mu.Unlock()
	if !src2Exists || !dst2Exists {
		t.Fatalf("expected chunk2 and chunk2.fsl both preserved, got srcExists=%v dstExists=%v", src2Exists, dst2Exists)
	}

	// Case 3: Normal MOVE when destination does not exist -> moves cleanly.
	if err := storage.MoveFile(0, "chunks/fd/chunk3", "chunks/fd/chunk3.fsl"); err != nil {
		t.Fatalf("normal MoveFile failed: %v", err)
	}
	mu.Lock()
	_, src3Exists := files["/root/chunks/fd/chunk3"]
	_, dst3Exists := files["/root/chunks/fd/chunk3.fsl"]
	mu.Unlock()
	if src3Exists || !dst3Exists {
		t.Fatalf("expected chunk3 moved to chunk3.fsl, got srcExists=%v dstExists=%v", src3Exists, dst3Exists)
	}
}

func TestWebDAVStorageOSSSignedProxyAndRedirect(t *testing.T) {
	setTestingT(t)
	origMkdirDelay := webdavMkdirDelay
	origRetryBase := webdavRetryBaseMs
	webdavMkdirDelay = time.Millisecond
	webdavRetryBaseMs = 1
	defer func() {
		webdavMkdirDelay = origMkdirDelay
		webdavRetryBaseMs = origRetryBase
	}()

	payload := []byte("config-bytes")
	var serverURL string

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case "PROPFIND":
			w.WriteHeader(http.StatusMultiStatus)
			fmt.Fprintf(w, `<?xml version="1.0" encoding="utf-8"?><D:multistatus xmlns:D="DAV:"><D:response><D:href>%s</D:href><D:propstat><D:prop><D:resourcetype><D:collection/></D:resourcetype></D:prop></D:propstat></D:response></D:multistatus>`, r.URL.Path)
		case "MKCOL":
			w.WriteHeader(http.StatusCreated)
		case "PUT":
			if r.Header.Get("Content-Type") != "application/octet-stream" {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			w.WriteHeader(http.StatusCreated)
		case "GET":
			// Simulate OSS-signed local proxy: reject GET if Content-Type is non-empty
			if strings.HasPrefix(r.URL.Path, "/dav/quark/") {
				if r.Header.Get("Content-Type") != "" {
					w.WriteHeader(http.StatusForbidden)
					return
				}
				w.WriteHeader(http.StatusOK)
				w.Write(payload)
				return
			}
			// Simulate regular non-OSS WebDAV path: still receives application/octet-stream,
			// unless 302 redirected to an OSS presigned URL.
			if r.URL.Path == "/dav/other/redirect_oss" {
				if r.Header.Get("Content-Type") != "application/octet-stream" {
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				http.Redirect(w, r, serverURL+"/oss_signed?OSSAccessKeyId=test&Signature=abc", http.StatusFound)
				return
			}
			if r.URL.Path == "/oss_signed" {
				if r.Header.Get("Content-Type") != "" {
					w.WriteHeader(http.StatusForbidden)
					return
				}
				w.WriteHeader(http.StatusOK)
				w.Write(payload)
				return
			}
			if r.URL.Path == "/dav/other/config" || r.URL.Path == "/dav/onedrive/backup/quark/config" {
				if r.Header.Get("Content-Type") != "application/octet-stream" {
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				w.WriteHeader(http.StatusOK)
				w.Write(payload)
				return
			}
			w.WriteHeader(http.StatusNotFound)
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	}))
	defer ts.Close()
	serverURL = ts.URL

	u, err := url.Parse(ts.URL)
	if err != nil {
		t.Fatalf("parse url: %v", err)
	}
	port, _ := strconv.Atoi(u.Port())

	// 1. OSS-signed proxy path (e.g., quark) omits Content-Type on GET, keeps it on PUT.
	quarkStorage, err := CreateWebDAVStorage(u.Hostname(), port, "share", "pwd", "dav/quark/backup/dbx", true, 1)
	if err != nil {
		t.Fatalf("CreateWebDAVStorage(quark) failed: %v", err)
	}
	if err := quarkStorage.UploadFile(0, "config", payload); err != nil {
		t.Fatalf("UploadFile(quark) failed: %v", err)
	}
	config := CreateConfig()
	chunk := CreateChunk(config, true)
	chunk.Reset(false)
	if err := quarkStorage.DownloadFile(0, "config", chunk); err != nil {
		t.Fatalf("DownloadFile(quark) failed (expected no Content-Type header): %v", err)
	}
	if !bytes.Equal(chunk.GetBytes(), payload) {
		t.Fatalf("got %q, want %q", chunk.GetBytes(), payload)
	}

	// 2. Non-OSS WebDAV path keeps existing Content-Type behavior, and strips Content-Type on 302 to OSS signed URL.
	otherStorage, err := CreateWebDAVStorage(u.Hostname(), port, "share", "pwd", "dav/other", true, 1)
	if err != nil {
		t.Fatalf("CreateWebDAVStorage(other) failed: %v", err)
	}
	chunk.Reset(false)
	if err := otherStorage.DownloadFile(0, "config", chunk); err != nil {
		t.Fatalf("DownloadFile(other) failed: %v", err)
	}
	chunk.Reset(false)
	if err := otherStorage.DownloadFile(0, "redirect_oss", chunk); err != nil {
		t.Fatalf("DownloadFile(redirect_oss) failed: %v", err)
	}

	// 3. Deep directory with the same name (e.g., /dav/onedrive/backup/quark) must NOT be misclassified.
	deepStorage, err := CreateWebDAVStorage(u.Hostname(), port, "share", "pwd", "dav/onedrive/backup/quark", true, 1)
	if err != nil {
		t.Fatalf("CreateWebDAVStorage(deep) failed: %v", err)
	}
	chunk.Reset(false)
	if err := deepStorage.DownloadFile(0, "config", chunk); err != nil {
		t.Fatalf("DownloadFile(deep) failed (expected Content-Type preserved): %v", err)
	}
}

func TestWebDAVStorageCloudDriveUploadResilience(t *testing.T) {
	setTestingT(t)
	origMkdirDelay := webdavMkdirDelay
	origRetryBase := webdavRetryBaseMs
	origRateLimitBase := webdavRateLimitBaseMs
	webdavMkdirDelay = time.Millisecond
	webdavRetryBaseMs = 1
	webdavRateLimitBaseMs = 1
	defer func() {
		webdavMkdirDelay = origMkdirDelay
		webdavRetryBaseMs = origRetryBase
		webdavRateLimitBaseMs = origRateLimitBase
	}()

	var mu sync.Mutex
	dirs := map[string]bool{
		"/dav/quark/backup/dbx":           true,
		"/dav/quark/backup/dbx/snapshots": true,
		"/dav/quark/backup/dbx/chunks":    true,
		"/dav/quark/backup/dbx/chunks/aa": true, // pre-existing chunk subdir
	}
	files := map[string][]byte{}
	var putChunk1Calls int32
	var putChunk2Calls int32
	var mkcolAaCalls int32
	var mkcol4bCalls int32
	var propfindMissingDirCalls int32
	rateLimitAaOnce := int32(0)

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		cleanPath := strings.TrimRight(r.URL.Path, "/")
		switch r.Method {
		case "PROPFIND":
			if strings.HasPrefix(cleanPath, "/dav/quark/backup/dbx/chunks/95/") {
				atomic.AddInt32(&propfindMissingDirCalls, 1)
			}
			mu.Lock()
			isDir := dirs[cleanPath]
			fileData, isFile := files[cleanPath]
			mu.Unlock()

			if isDir {
				w.WriteHeader(http.StatusMultiStatus)
				if cleanPath == "/dav/quark/backup/dbx/chunks" && r.Header.Get("Depth") == "1" {
					fmt.Fprintf(w, `<?xml version="1.0" encoding="utf-8"?><D:multistatus xmlns:D="DAV:">`+
						`<D:response><D:href>/dav/quark/backup/dbx/chunks/</D:href><D:propstat><D:prop><D:resourcetype><D:collection/></D:resourcetype></D:prop></D:propstat></D:response>`+
						`<D:response><D:href>/dav/quark/backup/dbx/chunks/aa/</D:href><D:propstat><D:prop><D:resourcetype><D:collection/></D:resourcetype></D:prop></D:propstat></D:response>`+
						`</D:multistatus>`)
					return
				}
				fmt.Fprintf(w, `<?xml version="1.0" encoding="utf-8"?><D:multistatus xmlns:D="DAV:"><D:response><D:href>%s</D:href><D:propstat><D:prop><D:resourcetype><D:collection/></D:resourcetype></D:prop></D:propstat></D:response></D:multistatus>`, r.URL.Path)
				return
			}
			if isFile {
				w.WriteHeader(http.StatusMultiStatus)
				fmt.Fprintf(w, `<?xml version="1.0" encoding="utf-8"?><D:multistatus xmlns:D="DAV:"><D:response><D:href>%s</D:href><D:propstat><D:prop><D:resourcetype></D:resourcetype><D:getcontentlength>%d</D:getcontentlength></D:prop></D:propstat></D:response></D:multistatus>`, r.URL.Path, len(fileData))
				return
			}
			w.WriteHeader(http.StatusNotFound)

		case "MKCOL":
			if cleanPath == "/dav/quark/backup/dbx/chunks/aa" {
				atomic.AddInt32(&mkcolAaCalls, 1)
			}
			if cleanPath == "/dav/quark/backup/dbx/chunks/4b" {
				n := atomic.AddInt32(&mkcol4bCalls, 1)
				// Simulate first MKCOL succeeding at API level, but parent listing initially missing until second MKCOL
				if n >= 2 {
					mu.Lock()
					dirs[cleanPath] = true
					mu.Unlock()
				}
				w.WriteHeader(http.StatusCreated)
				return
			}
			mu.Lock()
			already := dirs[cleanPath]
			dirs[cleanPath] = true
			mu.Unlock()
			if already {
				w.WriteHeader(http.StatusMethodNotAllowed)
				return
			}
			w.WriteHeader(http.StatusCreated)

		case "PUT":
			body, _ := io.ReadAll(r.Body)
			parent := cleanPath[:strings.LastIndex(cleanPath, "/")]
			mu.Lock()
			parentExists := dirs[parent]
			mu.Unlock()
			if !parentExists {
				w.WriteHeader(http.StatusConflict) // 409 when parent dir is not yet visible
				return
			}
			if strings.HasSuffix(cleanPath, "/chunks/aa/chunk1") {
				n := atomic.AddInt32(&putChunk1Calls, 1)
				mu.Lock()
				files[cleanPath] = body
				mu.Unlock()
				if n == 1 {
					// Simulate OpenList post-PUT ETag lookup 500 even though file was stored
					w.WriteHeader(http.StatusInternalServerError)
					return
				}
				w.WriteHeader(http.StatusNoContent)
				return
			}
			if strings.HasSuffix(cleanPath, "/chunks/4b/chunk2") {
				atomic.AddInt32(&putChunk2Calls, 1)
				mu.Lock()
				files[cleanPath] = body
				mu.Unlock()
				w.WriteHeader(http.StatusCreated)
				return
			}
			if strings.HasSuffix(cleanPath, "/chunks/aa/rate_limited_chunk") {
				if atomic.AddInt32(&rateLimitAaOnce, 1) == 1 {
					// Simulate transient 409 rate-limit on an already-confirmed directory chunks/aa
					w.WriteHeader(http.StatusConflict)
					return
				}
				mu.Lock()
				files[cleanPath] = body
				mu.Unlock()
				w.WriteHeader(http.StatusCreated)
				return
			}
			w.WriteHeader(http.StatusCreated)

		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	}))
	defer ts.Close()

	u, _ := url.Parse(ts.URL)
	port, _ := strconv.Atoi(u.Port())

	storage, err := CreateWebDAVStorage(u.Hostname(), port, "share", "pwd", "dav/quark/backup/dbx", true, 4)
	if err != nil {
		t.Fatalf("CreateWebDAVStorage failed: %v", err)
	}

	// 1. Pre-warmed chunks/aa from ListFiles("chunks") must NOT trigger MKCOL, and fake 500 after upload
	// must be detected via PROPFIND size match without re-uploading a second time.
	data1 := []byte("encrypted-chunk-payload-1234567890")
	if err := storage.UploadFile(0, "chunks/aa/chunk1", data1); err != nil {
		t.Fatalf("UploadFile(chunk1) failed on fake 500: %v", err)
	}
	if got := atomic.LoadInt32(&mkcolAaCalls); got != 0 {
		t.Fatalf("expected 0 MKCOL calls for pre-warmed chunks/aa, got %d", got)
	}
	if got := atomic.LoadInt32(&putChunk1Calls); got != 1 {
		t.Fatalf("expected exactly 1 PUT call when file exists with matching size after 500, got %d", got)
	}

	// 2. PUT receiving 409 due to invisible newly-created parent dir chunks/4b invalidates directoryCache,
	// re-issues MKCOL, and succeeds on retry.
	data2 := []byte("chunk2-payload")
	if err := storage.UploadFile(0, "chunks/4b/chunk2", data2); err != nil {
		t.Fatalf("UploadFile(chunk2) failed after 409 recovery: %v", err)
	}
	if got := atomic.LoadInt32(&mkcol4bCalls); got < 2 {
		t.Fatalf("expected MKCOL to be re-issued after 409, got %d calls", got)
	}
	if got := atomic.LoadInt32(&putChunk2Calls); got != 1 {
		t.Fatalf("expected 1 successful PUT after parent became visible, got %d", got)
	}

	// 3. GetFileInfo on a chunk under an uncreated chunks/95 subdir skips network PROPFIND completely.
	exist, _, _, err := storage.GetFileInfo(0, "chunks/95/nonexistent_chunk")
	if err != nil || exist {
		t.Fatalf("expected exist=false, err=nil for uncreated subdir, got exist=%v err=%v", exist, err)
	}
	if got := atomic.LoadInt32(&propfindMissingDirCalls); got != 0 {
		t.Fatalf("expected 0 PROPFIND requests for uncreated chunks/95 subdir, got %d", got)
	}

	// 4. Transient 409 rate-limit on already-confirmed chunks/aa retries PUT cleanly without MKCOL storm.
	if err := storage.UploadFile(0, "chunks/aa/rate_limited_chunk", data2); err != nil {
		t.Fatalf("UploadFile(rate_limited_chunk) failed: %v", err)
	}
	if got := atomic.LoadInt32(&mkcolAaCalls); got != 0 {
		t.Fatalf("expected 0 MKCOL calls when confirmed dir chunks/aa hits transient 409, got %d", got)
	}
}

func TestWebDAVStorageCloudDriveMoveFallback(t *testing.T) {
	setTestingT(t)
	origMkdirDelay := webdavMkdirDelay
	origRetryBase := webdavRetryBaseMs
	webdavMkdirDelay = time.Millisecond
	webdavRetryBaseMs = 1
	defer func() {
		webdavMkdirDelay = origMkdirDelay
		webdavRetryBaseMs = origRetryBase
	}()

	var mu sync.Mutex
	dirs := map[string]bool{
		"/dav/quark/backup/jellyfin":                                    true,
		"/dav/quark/backup/jellyfin/snapshots":                          true,
		"/dav/quark/backup/jellyfin/chunks":                             true,
		"/dav/quark/backup/jellyfin/chunks/6c":                          true,
		"/dav/quark/backup/jellyfin/chunks/6c/.openlist-copy-stale123":  true,
		"/dav/baidu/backup/jellyfin":                                    true,
		"/dav/baidu/backup/jellyfin/snapshots":                          true,
		"/dav/baidu/backup/jellyfin/chunks":                             true,
		"/dav/baidu/backup/jellyfin/chunks/6c":                          true,
	}
	files := map[string][]byte{
		"/dav/quark/backup/jellyfin/chunks/6c/chunk1":                        []byte("chunk1-fossilize-payload"),
		"/dav/quark/backup/jellyfin/chunks/6c/chunk3":                        []byte("chunk3-already-copied"),
		"/dav/quark/backup/jellyfin/chunks/6c/chunk3.fsl":                    []byte("chunk3-already-copied"),
		"/dav/quark/backup/jellyfin/chunks/6c/.openlist-backup-stale456":     []byte("stale-backup"),
		"/dav/baidu/backup/jellyfin/chunks/6c/chunk1":                        []byte("baidu-chunk1"),
		"/dav/baidu/backup/jellyfin/chunks/6c/chunk2":                        []byte("baidu-chunk2"),
	}

	var quarkMoveCalls int32
	var baiduMoveCalls int32
	var putChunk3FslCalls int32
	var deleteChunk1Calls int32

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		cleanPath := strings.TrimSuffix(r.URL.Path, "/")

		switch r.Method {
		case "PROPFIND":
			depth := r.Header.Get("Depth")
			mu.Lock()
			isDir := dirs[cleanPath]
			data, isFile := files[cleanPath]
			if isDir && depth == "1" && (cleanPath == "/dav/quark/backup/jellyfin/chunks" || cleanPath == "/dav/baidu/backup/jellyfin/chunks") {
				mu.Unlock()
				w.WriteHeader(http.StatusMultiStatus)
				fmt.Fprintf(w, `<?xml version="1.0" encoding="utf-8"?><D:multistatus xmlns:D="DAV:">`+
					`<D:response><D:href>%s/</D:href><D:propstat><D:prop><D:resourcetype><D:collection/></D:resourcetype></D:prop></D:propstat></D:response>`+
					`<D:response><D:href>%s/6c/</D:href><D:propstat><D:prop><D:resourcetype><D:collection/></D:resourcetype></D:prop></D:propstat></D:response>`+
					`</D:multistatus>`, cleanPath, cleanPath)
				return
			}
			if isDir && depth == "1" && cleanPath == "/dav/quark/backup/jellyfin/chunks/6c" {
				var resp strings.Builder
				resp.WriteString(`<?xml version="1.0" encoding="utf-8"?><D:multistatus xmlns:D="DAV:">`)
				resp.WriteString(`<D:response><D:href>/dav/quark/backup/jellyfin/chunks/6c/</D:href><D:propstat><D:prop><D:resourcetype><D:collection/></D:resourcetype></D:prop></D:propstat></D:response>`)
				for d := range dirs {
					if strings.HasPrefix(d, cleanPath+"/") {
						resp.WriteString(fmt.Sprintf(`<D:response><D:href>%s/</D:href><D:propstat><D:prop><D:resourcetype><D:collection/></D:resourcetype></D:prop></D:propstat></D:response>`, d))
					}
				}
				for f, b := range files {
					if strings.HasPrefix(f, cleanPath+"/") {
						resp.WriteString(fmt.Sprintf(`<D:response><D:href>%s</D:href><D:propstat><D:prop><D:getcontentlength>%d</D:getcontentlength><D:resourcetype/></D:prop></D:propstat></D:response>`, f, len(b)))
					}
				}
				resp.WriteString(`</D:multistatus>`)
				mu.Unlock()
				w.WriteHeader(http.StatusMultiStatus)
				w.Write([]byte(resp.String()))
				return
			}
			mu.Unlock()

			if isDir {
				w.WriteHeader(http.StatusMultiStatus)
				fmt.Fprintf(w, `<?xml version="1.0" encoding="utf-8"?><D:multistatus xmlns:D="DAV:"><D:response><D:href>%s</D:href><D:propstat><D:prop><D:resourcetype><D:collection/></D:resourcetype></D:prop></D:propstat></D:response></D:multistatus>`, r.URL.Path)
				return
			}
			if isFile {
				w.WriteHeader(http.StatusMultiStatus)
				fmt.Fprintf(w, `<?xml version="1.0" encoding="utf-8"?><D:multistatus xmlns:D="DAV:"><D:response><D:href>%s</D:href><D:propstat><D:prop><D:getcontentlength>%d</D:getcontentlength><D:resourcetype/></D:prop></D:propstat></D:response></D:multistatus>`, r.URL.Path, len(data))
				return
			}
			w.WriteHeader(http.StatusNotFound)

		case "MKCOL":
			mu.Lock()
			dirs[cleanPath] = true
			mu.Unlock()
			w.WriteHeader(http.StatusCreated)

		case "MOVE":
			if strings.HasPrefix(cleanPath, "/dav/quark/") {
				atomic.AddInt32(&quarkMoveCalls, 1)
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			atomic.AddInt32(&baiduMoveCalls, 1)
			destURL, err := url.Parse(r.Header.Get("Destination"))
			if err != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			destClean := strings.TrimSuffix(destURL.Path, "/")
			mu.Lock()
			data, ok := files[cleanPath]
			if !ok {
				mu.Unlock()
				w.WriteHeader(http.StatusNotFound)
				return
			}
			files[destClean] = data
			delete(files, cleanPath)
			mu.Unlock()
			w.WriteHeader(http.StatusCreated)

		case "GET":
			mu.Lock()
			data, ok := files[cleanPath]
			mu.Unlock()
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.WriteHeader(http.StatusOK)
			w.Write(data)

		case "PUT":
			if strings.HasSuffix(cleanPath, "/chunk3.fsl") {
				atomic.AddInt32(&putChunk3FslCalls, 1)
			}
			body, _ := io.ReadAll(r.Body)
			mu.Lock()
			files[cleanPath] = body
			mu.Unlock()
			w.WriteHeader(http.StatusCreated)

		case "DELETE":
			if cleanPath == "/dav/quark/backup/jellyfin/chunks/6c/chunk1" {
				if atomic.AddInt32(&deleteChunk1Calls, 1) == 1 {
					// OpenList handleDelete maps transient upstream cloud API errors to 405 Method Not Allowed.
					w.WriteHeader(http.StatusMethodNotAllowed)
					return
				}
			}
			mu.Lock()
			_, okFile := files[cleanPath]
			_, okDir := dirs[cleanPath]
			delete(files, cleanPath)
			delete(dirs, cleanPath)
			mu.Unlock()
			if !okFile && !okDir {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.WriteHeader(http.StatusNoContent)

		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	}))
	defer ts.Close()

	u, _ := url.Parse(ts.URL)
	port, _ := strconv.Atoi(u.Port())

	// A. Quark skips MOVE from initialization (0 MOVE requests -> 0 new .openlist-copy-* orphans)
	quarkStorage, err := CreateWebDAVStorage(u.Hostname(), port, "share", "pwd", "dav/quark/backup/jellyfin", true, 1)
	if err != nil {
		t.Fatalf("CreateWebDAVStorage(quark) failed: %v", err)
	}
	if err := quarkStorage.MoveFile(0, "chunks/6c/chunk1", "chunks/6c/chunk1.fsl"); err != nil {
		t.Fatalf("quark MoveFile(chunk1) failed: %v", err)
	}
	if got := atomic.LoadInt32(&quarkMoveCalls); got != 0 {
		t.Fatalf("expected 0 MOVE calls on quark mount, got %d", got)
	}

	// Destination .fsl already exists with matching size -> deletes source without re-uploading.
	if err := quarkStorage.MoveFile(0, "chunks/6c/chunk3", "chunks/6c/chunk3.fsl"); err != nil {
		t.Fatalf("quark MoveFile(chunk3) failed: %v", err)
	}
	if got := atomic.LoadInt32(&putChunk3FslCalls); got != 0 {
		t.Fatalf("expected 0 PUT calls when chunk3.fsl already matches size, got %d", got)
	}

	// ListFiles("chunks/6c") automatically deletes leftover .openlist-copy-* and .openlist-backup-* entries and hides them.
	listed, _, err := quarkStorage.ListFiles(0, "chunks/6c")
	if err != nil {
		t.Fatalf("ListFiles(chunks/6c) failed: %v", err)
	}
	for _, item := range listed {
		if strings.Contains(item, ".openlist-") {
			t.Fatalf("expected .openlist-* staging entries filtered from ListFiles, got %q", item)
		}
	}
	mu.Lock()
	if dirs["/dav/quark/backup/jellyfin/chunks/6c/.openlist-copy-stale123"] {
		t.Errorf("expected leftover .openlist-copy-stale123 dir to be auto-deleted")
	}
	if _, ok := files["/dav/quark/backup/jellyfin/chunks/6c/.openlist-backup-stale456"]; ok {
		t.Errorf("expected leftover .openlist-backup-stale456 file to be auto-deleted")
	}
	mu.Unlock()

	// B. Other cloud drive mounts (e.g. baidu) keep native WebDAV MOVE directly.
	baiduStorage, err := CreateWebDAVStorage(u.Hostname(), port, "share", "pwd", "dav/baidu/backup/jellyfin", true, 1)
	if err != nil {
		t.Fatalf("CreateWebDAVStorage(baidu) failed: %v", err)
	}
	if err := baiduStorage.MoveFile(0, "chunks/6c/chunk1", "chunks/6c/chunk1.fsl"); err != nil {
		t.Fatalf("baidu MoveFile(chunk1) failed: %v", err)
	}
	if err := baiduStorage.MoveFile(0, "chunks/6c/chunk2", "chunks/6c/chunk2.fsl"); err != nil {
		t.Fatalf("baidu MoveFile(chunk2) failed: %v", err)
	}
	if got := atomic.LoadInt32(&baiduMoveCalls); got != 2 {
		t.Fatalf("expected native MOVE calls on baidu, got %d", got)
	}
	if got := atomic.LoadInt32(&deleteChunk1Calls); got != 2 {
		t.Fatalf("expected DELETE to retry transient OpenList 405 until real 204, got %d calls", got)
	}
}
