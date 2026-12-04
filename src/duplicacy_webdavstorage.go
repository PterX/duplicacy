// Copyright (c) Acrosync LLC. All rights reserved.
// Free for personal use and commercial trial
// Commercial use requires per-user licenses available from https://duplicacy.com
//
//
// This storage backend is based on the work by Yuri Karamani from https://github.com/karamani/webdavclnt,
// released under the MIT license.
//
package duplicacy

import (
	"bytes"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	//"net/http/httputil"
	"strconv"
	"strings"
	"sync"
	"time"
	"io/ioutil"
)

type WebDAVStorage struct {
	StorageBase

	host       string
	port       int
	username   string
	password   string
	storageDir string
	useHTTP    bool

	client             *http.Client
	threads            int
	directoryCache     map[string]int // 1 = newly created, 2 = confirmed existing on remote
	directoryCacheLock sync.Mutex     // lock for accessing directoryCache
	mkdirLock          sync.Mutex     // serializes MKCOL calls to avoid concurrent folder creation races
	chunksDirListed    bool           // true once initial ListFiles("chunks") has populated existing subdirs
	disableMove        bool           // true for mounts (e.g. quark) that must use GET+PUT+DELETE instead of MOVE
}

var (
	webdavRetryBaseMs     = 500
	webdavRateLimitBaseMs = 2500
	webdavMkdirDelay      = 2000 * time.Millisecond
)

var (
	errWebDAVAuthorizationFailure = errors.New("Authentication failed")
	errWebDAVMovedPermanently     = errors.New("Moved permanently")
	errWebDAVNotExist             = errors.New("Path does not exist")
	errWebDAVDestinationExists    = errors.New("Destination already exists")
	errWebDAVMaximumBackoff       = errors.New("Maximum backoff reached")
	errWebDAVMethodNotAllowed     = errors.New("Method not allowed")
)

func CreateWebDAVStorage(host string, port int, username string, password string, storageDir string, useHTTP bool, threads int) (storage *WebDAVStorage, err error) {
	if len(storageDir) > 0 && storageDir[len(storageDir)-1] != '/' {
		storageDir += "/"
	}
	if threads <= 0 {
		threads = 1
	}

	storage = &WebDAVStorage{
		host:       host,
		port:       port,
		username:   username,
		password:   password,
		storageDir: "",
		useHTTP:    useHTTP,

		client:         &http.Client{},
		threads:        threads,
		directoryCache: make(map[string]int),
	}

	// Do not follow 301 redirects (used by WebDAV servers to indicate directories),
	// while still following 302/307/308 redirects (e.g., aliyunpan download redirects).
	storage.client.CheckRedirect = func(req *http.Request, via []*http.Request) error {
		if req.Response != nil && req.Response.StatusCode == http.StatusMovedPermanently {
			return http.ErrUseLastResponse
		}
		if len(via) >= 10 {
			return errors.New("stopped after 10 redirects")
		}
		// fix aliyunpan 302 and OSS/S3 presigned redirect headers
		// LOG_INFO("debug", "Request: %s", req.URL.Host)
		if strings.Contains(req.URL.Host, "aliyundrive") || strings.Contains(req.URL.Host, "alipan") {
			req.Header.Set("Referer", "https://www.aliyundrive.com/")
		}
		if isOSSOrS3SignedURL(req.URL.Host, req.URL.RawQuery) {
			req.Header.Del("Authorization")
			req.Header.Del("Content-Type")
		}
		return nil
	}

	exist, isDir, _, err := storage.GetFileInfo(0, storageDir)
	if err != nil {
		return nil, err
	}
	if !exist {
		return nil, fmt.Errorf("Storage path %s does not exist", storageDir)
	}
	if !isDir {
		return nil, fmt.Errorf("Storage path %s is not a directory", storageDir)
	}
	storage.storageDir = storageDir

	for _, dir := range []string{"snapshots", "chunks"} {
		storage.CreateDirectory(0, dir)
	}
	if storage.isCloudDriveProxy() {
		storage.disableMove = storage.shouldDisableMove()
		// Pre-warm existing chunk subdirectories so we don't issue redundant MKCOL or PROPFIND requests.
		if _, _, listErr := storage.ListFiles(0, "chunks"); listErr == nil {
			storage.chunksDirListed = true
		}
	}

	storage.DerivedStorage = storage
	storage.SetDefaultNestingLevels([]int{0}, 0)
	return storage, nil
}

func isOSSOrS3SignedURL(rawHost string, rawQuery string) bool {
	host := strings.ToLower(rawHost)
	query := strings.ToLower(rawQuery)
	if strings.Contains(query, "ossaccesskeyid=") ||
		strings.Contains(query, "x-oss-signature=") ||
		strings.Contains(query, "x-amz-signature=") ||
		strings.Contains(query, "awsaccesskeyid=") ||
		strings.Contains(query, "q-signature=") {
		return true
	}
	return strings.Contains(host, "aliyundrive") ||
		strings.Contains(host, "alipan") ||
		strings.Contains(host, "aliyuncs.com") ||
		strings.Contains(host, "alikunlun.com") ||
		strings.Contains(host, "amazonaws.com") ||
		strings.Contains(host, "myqcloud.com")
}

func (storage *WebDAVStorage) firstMountDir() string {
	trimmed := strings.Trim(strings.ToLower(storage.storageDir), "/")
	if trimmed == "" {
		return ""
	}
	segs := strings.Split(trimmed, "/")
	firstDir := segs[0]
	if (firstDir == "dav" || firstDir == "webdav") && len(segs) > 1 {
		firstDir = segs[1]
	}
	return firstDir
}

func (storage *WebDAVStorage) isOSSOrS3SignedProxy() bool {
	switch storage.firstMountDir() {
	case "quark", "aliyun", "aliyundrive", "alipan", "oss", "s3", "cos", "minio":
		return true
	}
	return false
}

func (storage *WebDAVStorage) isCloudDriveProxy() bool {
	switch storage.firstMountDir() {
	case "quark", "aliyun", "aliyundrive", "alipan", "baidu", "google", "onedrive", "oss", "s3", "cos", "minio":
		return true
	}
	return false
}

func (storage *WebDAVStorage) shouldDisableMove() bool {
	// OpenList v4 WebDAV MOVE creates .openlist-copy-<uuid>/.openlist-backup-<uuid> staging
	// directories with zero delay, which fails on Quark eventual consistency and leaves orphan dirs.
	switch storage.firstMountDir() {
	case "quark":
		return true
	}
	return false
}

func (storage *WebDAVStorage) createConnectionString(uri string) string {

	url := storage.host

	if storage.useHTTP {
		url = "http://" + url
	} else {
		url = "https://" + url
	}

	if storage.port > 0 {
		url += fmt.Sprintf(":%d", storage.port)
	}
	return url + "/" + storage.storageDir + uri
}

func (storage *WebDAVStorage) retry(backoff int) int {
	return storage.retryWithBase(backoff, webdavRetryBaseMs)
}

func (storage *WebDAVStorage) retryWithBase(backoff int, baseMs int) int {
	if baseMs <= 0 {
		baseMs = 1
	}
	delay := rand.Intn(backoff*baseMs) + backoff*baseMs
	time.Sleep(time.Duration(delay) * time.Millisecond)
	backoff *= 2
	return backoff
}

func (storage *WebDAVStorage) markParentConfirmed(uri string) {
	if slash := strings.LastIndex(uri, "/"); slash > 0 {
		parent := strings.TrimRight(uri[:slash], "/")
		if parent != "" {
			storage.directoryCacheLock.Lock()
			storage.directoryCache[parent] = 2
			storage.directoryCacheLock.Unlock()
		}
	}
}

func (storage *WebDAVStorage) sendRequest(method string, uri string, depth int, data []byte, extraHeaders ...map[string]string) (io.ReadCloser, http.Header, error) {
	body, header, _, err := storage.sendRequestWithStatus(method, uri, depth, data, extraHeaders...)
	return body, header, err
}

func (storage *WebDAVStorage) sendRequestWithStatus(method string, uri string, depth int, data []byte, extraHeaders ...map[string]string) (io.ReadCloser, http.Header, int, error) {

	backoff := 1
	retriedParentMkcol := false
	for i := 0; i < 8; i++ {

		var dataReader io.Reader
		headers := make(map[string]string)
		if method == "PROPFIND" {
			headers["Content-Type"] = "application/xml"
			headers["Depth"] = fmt.Sprintf("%d", depth)
			dataReader = bytes.NewReader(data)
		} else if method == "PUT" {
			headers["Content-Type"] = "application/octet-stream"
			headers["Content-Length"] = fmt.Sprintf("%d", len(data))
			if storage.UploadRateLimit <= 0 {
				dataReader = bytes.NewReader(data)
			} else {
				dataReader = CreateRateLimitedReader(data, storage.UploadRateLimit/storage.threads)
			}
		} else if method == "MOVE" {
			headers["Destination"] = storage.createConnectionString(string(data))
			headers["Content-Type"] = "application/octet-stream"
			dataReader = bytes.NewReader([]byte(""))
		} else if method == "GET" && storage.isOSSOrS3SignedProxy() {
			dataReader = nil
		} else {
			headers["Content-Type"] = "application/octet-stream"
			dataReader = bytes.NewReader(data)
		}

		request, err := http.NewRequest(method, storage.createConnectionString(uri), dataReader)
		if err != nil {
			return nil, nil, 0, err
		}

		if len(storage.username) > 0 {
			request.SetBasicAuth(storage.username, storage.password)
		}

		for key, value := range headers {
			request.Header.Set(key, value)
		}

		for _, extraHeader := range extraHeaders {
			for key, value := range extraHeader {
				request.Header.Set(key, value)
			}
		}

		if method == "PUT" {
			request.ContentLength = int64(len(data))
		}

		//requestDump, err := httputil.DumpRequest(request, true)
		//LOG_INFO("debug", "Request: %s", requestDump)

		response, err := storage.client.Do(request)
		if err != nil {
			LOG_TRACE("WEBDAV_ERROR", "URL request '%s %s' returned an error (%v)", method, uri, err)
			backoff = storage.retry(backoff)
			continue
		}

		if response.StatusCode < 300 {
			if method == "PUT" {
				storage.markParentConfirmed(uri)
			}
			return response.Body, response.Header, response.StatusCode, nil
		}

		io.Copy(ioutil.Discard, response.Body)
		response.Body.Close()

		if response.StatusCode == 301 {
			return nil, nil, response.StatusCode, errWebDAVMovedPermanently
		}

		if response.StatusCode == 404 {
			// Retry if it is UPLOAD, otherwise return immediately
			if method != "PUT" {
				return nil, nil, response.StatusCode, errWebDAVNotExist
			}
		} else if response.StatusCode == 405 {
			// OpenList WebDAV handlePut/handleDelete map transient upstream cloud API errors to 405.
			if (method != "PUT" && method != "DELETE") || !storage.isCloudDriveProxy() {
				return nil, nil, response.StatusCode, errWebDAVMethodNotAllowed
			}
		} else if response.StatusCode == http.StatusRequestedRangeNotSatisfiable {
			return nil, nil, response.StatusCode, ErrRangeNotSatisfiable
		}
		if storage.isCloudDriveProxy() && (response.StatusCode == 409 || response.StatusCode == 429 || response.StatusCode == 503) {
			backoff = storage.retryWithBase(backoff, webdavRateLimitBaseMs)
		} else {
			backoff = storage.retry(backoff)
		}
		if method == "MOVE" {
			if exist, _, _, checkErr := storage.GetFileInfo(0, string(data)); checkErr == nil && exist {
				return nil, nil, response.StatusCode, errWebDAVDestinationExists
			}
		} else if method == "PUT" && storage.isCloudDriveProxy() {
			if response.StatusCode >= 500 || response.StatusCode == 405 {
				// Cloud drive proxies (e.g., OpenList + Quark) may return 500 on post-PUT ETag lookup
				// due to eventual consistency even though the upload already succeeded.
				if exist, isDir, size, checkErr := storage.GetFileInfo(0, uri); checkErr == nil && exist && !isDir && size == int64(len(data)) {
					storage.markParentConfirmed(uri)
					LOG_TRACE("WEBDAV_PUT", "File %s (size %d) already exists after PUT status %d; skipping retry",
						uri, size, response.StatusCode)
					return ioutil.NopCloser(bytes.NewReader(nil)), response.Header, http.StatusCreated, nil
				}
			} else if (response.StatusCode == 404 || response.StatusCode == 409) && !retriedParentMkcol {
				// Only re-issue MKCOL once if the parent directory has NOT already been confirmed to exist.
				// If the parent is already confirmed (state == 2), 409 is API rate-limiting so avoid MKCOL storms.
				if slash := strings.LastIndex(uri, "/"); slash > 0 {
					parent := strings.TrimRight(uri[:slash], "/")
					if parent != "" {
						storage.directoryCacheLock.Lock()
						state := storage.directoryCache[parent]
						if state < 2 {
							delete(storage.directoryCache, parent)
						}
						storage.directoryCacheLock.Unlock()
						if state < 2 {
							retriedParentMkcol = true
							storage.CreateDirectory(0, parent)
						}
					}
				}
			}
		} else if method == "MKCOL" && storage.isCloudDriveProxy() && response.StatusCode >= 500 {
			// If MKCOL returned 5xx after actually creating the directory, check once before retrying.
			if existDir, isDir, _, checkErr := storage.GetFileInfo(0, uri); checkErr == nil && existDir && isDir {
				LOG_TRACE("WEBDAV_MKDIR", "Directory %s already exists after MKCOL status %d; skipping retry",
					uri, response.StatusCode)
				return ioutil.NopCloser(bytes.NewReader(nil)), response.Header, http.StatusCreated, nil
			}
		}
		LOG_INFO("WEBDAV_RETRY", "URL request '%s %s' returned status code %d", method, uri, response.StatusCode)
	}
	return nil, nil, 0, errWebDAVMaximumBackoff
}

type WebDAVProperties map[string]string

type WebDAVPropValue struct {
	XMLName xml.Name `xml:""`
	Value   string   `xml:",innerxml"`
}

type WebDAVProp struct {
	PropList []WebDAVPropValue `xml:",any"`
}

type WebDAVPropStat struct {
	Prop *WebDAVProp `xml:"prop"`
}

type WebDAVResponse struct {
	Href     string          `xml:"href"`
	PropStat *WebDAVPropStat `xml:"propstat"`
}

type WebDAVMultiStatus struct {
	Responses []WebDAVResponse `xml:"response"`
}

func (storage *WebDAVStorage) getProperties(uri string, depth int, properties ...string) (map[string]WebDAVProperties, error) {

	maxTries := 3
	for tries := 0; ; tries++ {
		propfind := "<prop>"
		for _, p := range properties {
			propfind += fmt.Sprintf("<%s/>", p)
		}
		propfind += "</prop>"

		body := fmt.Sprintf(`<?xml version="1.0" encoding="utf-8" ?><propfind xmlns="DAV:">%s</propfind>`, propfind)

		readCloser, _, err := storage.sendRequest("PROPFIND", uri, depth, []byte(body))
		if err != nil {
			return nil, err
		}
		defer readCloser.Close()
		defer io.Copy(ioutil.Discard, readCloser)

		object := WebDAVMultiStatus{}
		err = xml.NewDecoder(readCloser).Decode(&object)
		if err != nil {
			if strings.Contains(err.Error(), "unexpected EOF") && tries < maxTries {
				LOG_WARN("WEBDAV_RETRY", "Retrying on %v", err)
				continue
			}
			return nil, err
		}

		if object.Responses == nil || len(object.Responses) == 0 {
			return nil, errors.New("no WebDAV responses")
		}

		responses := make(map[string]WebDAVProperties)

		for _, responseTag := range object.Responses {

			if responseTag.PropStat == nil || responseTag.PropStat.Prop == nil || responseTag.PropStat.Prop.PropList == nil {
				return nil, errors.New("no WebDAV properties")
			}

			properties := make(WebDAVProperties)
			for _, prop := range responseTag.PropStat.Prop.PropList {
				properties[prop.XMLName.Local] = prop.Value
			}

			responseKey := responseTag.Href
			responses[responseKey] = properties

		}

		return responses, nil
	}
}

// ListFiles return the list of files and subdirectories under 'dir'.  A subdirectories returned must have a trailing '/', with
// a size of 0.  If 'dir' is 'snapshots', only subdirectories will be returned.  If 'dir' is 'snapshots/repository_id', then only
// files will be returned.  If 'dir' is 'chunks', the implementation can return the list either recusively or non-recusively.
func (storage *WebDAVStorage) ListFiles(threadIndex int, dir string) (files []string, sizes []int64, err error) {
	if dir[len(dir)-1] != '/' {
		dir += "/"
	}
	properties, err := storage.getProperties(dir, 1, "getcontentlength", "resourcetype")
	if err != nil {
		return nil, nil, err
	}

	prefixLength := len(storage.storageDir) + len(dir) + 1

	for file, m := range properties {
		if len(file) <= prefixLength {
			continue
		}

		if storage.isCloudDriveProxy() && strings.HasPrefix(dir, "chunks/") {
			rawName := strings.Trim(file[prefixLength:], "/")
			if strings.HasPrefix(rawName, ".openlist-copy-") ||
				strings.HasPrefix(rawName, ".openlist-backup-") ||
				strings.HasSuffix(rawName, ".openlist_to_delete") {
				LOG_INFO("WEBDAV_CLEAN", "Removing leftover OpenList staging entry %s", dir+rawName)
				_ = storage.DeleteFile(threadIndex, dir+rawName)
				continue
			}
		}

		isDir := false
		size := 0
		if resourceType, exist := m["resourcetype"]; exist && strings.Contains(resourceType, "collection") {
			isDir = true
		} else if length, exist := m["getcontentlength"]; exist {
			if length == "" {
				isDir = true
			} else {
				size, _ = strconv.Atoi(length)
			}
		} else {
			continue
		}

		if !isDir {
			if dir != "snapshots/" {
				files = append(files, file[prefixLength:])
				sizes = append(sizes, int64(size))
			}
		} else {
			// This is a dir
			file := file[prefixLength:]
			if file[len(file)-1] != '/' {
				file += "/"
			}
			files = append(files, file)
			sizes = append(sizes, int64(0))

			// Add the directory to the directory cache as confirmed existing (state = 2)
			storage.directoryCacheLock.Lock()
			storage.directoryCache[strings.TrimRight(dir+file, "/")] = 2
			storage.directoryCacheLock.Unlock()

		}
	}

	return files, sizes, nil
}

// GetFileInfo returns the information about the file or directory at 'filePath'.
func (storage *WebDAVStorage) GetFileInfo(threadIndex int, filePath string) (exist bool, isDir bool, size int64, err error) {
	if storage.chunksDirListed && strings.HasPrefix(filePath, "chunks/") {
		if slash := strings.LastIndex(filePath, "/"); slash > len("chunks") {
			parent := filePath[:slash]
			if strings.Count(parent, "/") == 1 {
				storage.directoryCacheLock.Lock()
				_, parentExists := storage.directoryCache[parent]
				storage.directoryCacheLock.Unlock()
				if !parentExists {
					// Parent chunk subdirectory hasn't been created yet, so the chunk cannot exist; save a PROPFIND call.
					return false, false, 0, nil
				}
			}
		}
	}

	properties, err := storage.getProperties(filePath, 0, "getcontentlength", "resourcetype")
	if err != nil {
		if err == errWebDAVNotExist {
			return false, false, 0, nil
		}
		if err == errWebDAVMovedPermanently {
			// This must be a directory
			return true, true, 0, nil
		}
		return false, false, 0, err
	}

	m, exist := properties["/"+storage.storageDir+filePath]

	// If no properties exist for the given filePath, remove the trailing / from filePath and search again
	if !exist && filePath != "" && filePath[len(filePath) - 1] == '/' {
		m, exist = properties["/"+storage.storageDir+filePath[:len(filePath) - 1]]
	}

	if !exist {
		return false, false, 0, nil
	} else if resourceType, exist := m["resourcetype"]; exist && strings.Contains(resourceType, "collection") {
		return true, true, 0, nil
	} else if length, exist := m["getcontentlength"]; exist && length != "" {
		value, _ := strconv.Atoi(length)
		return true, false, int64(value), nil
	} else {
		return true, true, 0, nil
	}
}

// DeleteFile deletes the file or directory at 'filePath'.
func (storage *WebDAVStorage) DeleteFile(threadIndex int, filePath string) (err error) {
	readCloser, _, err := storage.sendRequest("DELETE", filePath, 0, []byte(""))
	if err != nil {
		return err
	}
	io.Copy(ioutil.Discard, readCloser)
	readCloser.Close()
	return nil
}

// MoveFile renames the file.
func (storage *WebDAVStorage) MoveFile(threadIndex int, from string, to string) (err error) {
	if from == to {
		return nil
	}

	if storage.disableMove {
		return storage.moveByCopyAndDelete(threadIndex, from, to)
	}

	readCloser, _, err := storage.sendRequest("MOVE", from, 0, []byte(to))
	if err != nil {
		if err == errWebDAVDestinationExists {
			LOG_TRACE("WEBDAV_MOVE", "Destination %s created during MOVE retry; skipping remaining retries for %s", to, from)
			return nil
		}
		if exist, _, _, checkErr := storage.GetFileInfo(threadIndex, to); checkErr == nil && exist {
			LOG_TRACE("WEBDAV_MOVE", "Destination %s exists after MOVE error (%v); ignoring error for %s", to, err, from)
			return nil
		}
		return err
	}
	io.Copy(ioutil.Discard, readCloser)
	readCloser.Close()
	return nil
}

func (storage *WebDAVStorage) moveByCopyAndDelete(threadIndex int, from string, to string) error {
	srcExist, srcIsDir, srcSize, srcErr := storage.GetFileInfo(threadIndex, from)
	if srcErr != nil {
		return srcErr
	}
	dstExist, dstIsDir, dstSize, dstErr := storage.GetFileInfo(threadIndex, to)
	if dstErr != nil {
		return dstErr
	}

	if !srcExist {
		if dstExist && !dstIsDir {
			return nil
		}
		return errWebDAVNotExist
	}
	if srcIsDir {
		return fmt.Errorf("cannot move directory %s via copy fallback", from)
	}
	if dstExist && !dstIsDir && dstSize == srcSize {
		if delErr := storage.DeleteFile(threadIndex, from); delErr != nil && delErr != errWebDAVNotExist {
			return delErr
		}
		return nil
	}

	threads := storage.threads
	if threads <= 0 {
		threads = 1
	}

	var payload []byte
	for attempt := 0; attempt < 3; attempt++ {
		readCloser, _, getErr := storage.sendRequest("GET", from, 0, nil)
		if getErr != nil {
			if attempt == 2 {
				return getErr
			}
			storage.retry(1 << uint(attempt))
			continue
		}
		var buf bytes.Buffer
		if srcSize > 0 {
			buf.Grow(int(srcSize))
		}
		_, copyErr := RateLimitedCopy(&buf, readCloser, storage.DownloadRateLimit/threads)
		readCloser.Close()
		if copyErr != nil {
			if attempt == 2 {
				return copyErr
			}
			storage.retry(1 << uint(attempt))
			continue
		}
		if srcSize >= 0 && int64(buf.Len()) != srcSize {
			sizeErr := fmt.Errorf("incomplete download of %s during move fallback: got %d bytes, expected %d", from, buf.Len(), srcSize)
			if attempt == 2 {
				return sizeErr
			}
			storage.retry(1 << uint(attempt))
			continue
		}
		payload = buf.Bytes()
		break
	}

	if upErr := storage.UploadFile(threadIndex, to, payload); upErr != nil {
		return upErr
	}

	if !strings.HasSuffix(to, ".fsl") && webdavMkdirDelay > 0 {
		// OpenList handleDelete calls fs.List(parentPath, Refresh: true). When resurrecting a fossil back
		// to an active chunk, wait for cloud eventual consistency before DELETE refreshes parent dirCache.
		time.Sleep(webdavMkdirDelay)
	}

	if delErr := storage.DeleteFile(threadIndex, from); delErr != nil && delErr != errWebDAVNotExist {
		return delErr
	}
	return nil
}

// createParentDirectory creates the parent directory if it doesn't exist in the cache
func (storage *WebDAVStorage) createParentDirectory(threadIndex int, dir string) (err error) {

	found := strings.LastIndex(dir, "/")
	if found == -1 {
		return nil
	}
	parent := dir[:found]

	return storage.CreateDirectory(threadIndex, parent)
}

// CreateDirectory creates a new directory.
func (storage *WebDAVStorage) CreateDirectory(threadIndex int, dir string) (err error) {
	for dir != "" && dir[len(dir)-1] == '/' {
		dir = dir[:len(dir)-1]
	}

	if dir == "" {
		return nil
	}

	storage.directoryCacheLock.Lock()
	_, exist := storage.directoryCache[dir]
	storage.directoryCacheLock.Unlock()

	if exist {
		return nil
	}

	// If there is an error in creating the parent directory, proceed anyway
	storage.createParentDirectory(threadIndex, dir)

	storage.mkdirLock.Lock()
	defer storage.mkdirLock.Unlock()

	storage.directoryCacheLock.Lock()
	_, exist = storage.directoryCache[dir]
	storage.directoryCacheLock.Unlock()
	if exist {
		return nil
	}

	readCloser, _, err := storage.sendRequest("MKCOL", dir, 0, []byte(""))
	if err != nil {
		if err == errWebDAVMethodNotAllowed || err == errWebDAVMovedPermanently || err == io.EOF {
			// We simply ignore these errors and assume that the directory already exists
			LOG_TRACE("WEBDAV_MKDIR", "Can't create directory %s: %v; error ignored", dir, err)
			storage.directoryCacheLock.Lock()
			storage.directoryCache[dir] = 2
			storage.directoryCacheLock.Unlock()
			return nil
		}
		if storage.isCloudDriveProxy() {
			if existDir, isDir, _, checkErr := storage.GetFileInfo(0, dir); checkErr == nil && existDir && isDir {
				storage.directoryCacheLock.Lock()
				storage.directoryCache[dir] = 1
				storage.directoryCacheLock.Unlock()
				return nil
			}
		}
		return err
	}
	io.Copy(ioutil.Discard, readCloser)
	readCloser.Close()

	storage.directoryCacheLock.Lock()
	storage.directoryCache[dir] = 1
	storage.directoryCacheLock.Unlock()

	if storage.isCloudDriveProxy() && webdavMkdirDelay > 0 {
		// Allow eventually consistent cloud drives (e.g., Quark) to make the new directory visible before PUT.
		time.Sleep(webdavMkdirDelay)
	}
	return nil
}

// DownloadFile reads the file at 'filePath' into the chunk.
func (storage *WebDAVStorage) DownloadFile(threadIndex int, filePath string, chunk *Chunk) (err error) {
	readCloser, _, err := storage.sendRequest("GET", filePath, 0, nil)
	if err != nil {
		return err
	}
	defer readCloser.Close()

	_, err = RateLimitedCopy(chunk, readCloser, storage.DownloadRateLimit/storage.threads)
	return err
}

// DownloadFileRange appends to the chunk the content of the file at 'filePath' starting from 'offset'.
func (storage *WebDAVStorage) DownloadFileRange(threadIndex int, filePath string, offset int64, chunk *Chunk) (err error) {
	if offset <= 0 {
		return storage.DownloadFile(threadIndex, filePath, chunk)
	}

	headers := make(map[string]string)
	headers["Range"] = fmt.Sprintf("bytes=%d-", offset)
	readCloser, respHeaders, statusCode, err := storage.sendRequestWithStatus("GET", filePath, 0, nil, headers)
	if err != nil {
		return err
	}
	defer readCloser.Close()

	if statusCode != http.StatusPartialContent || !isValidContentRange(respHeaders.Get("Content-Range"), offset) {
		return ErrRangeNotSupported
	}

	_, err = RateLimitedCopy(chunk, readCloser, storage.DownloadRateLimit/storage.threads)
	return err
}

// UploadFile writes 'content' to the file at 'filePath'.
func (storage *WebDAVStorage) UploadFile(threadIndex int, filePath string, content []byte) (err error) {

	// If there is an error in creating the parent directory, proceed anyway
	storage.createParentDirectory(threadIndex, filePath)

	readCloser, _, err := storage.sendRequest("PUT", filePath, 0, content)
	if err != nil {
		return err
	}
	io.Copy(ioutil.Discard, readCloser)
	readCloser.Close()
	return nil
}

// If a local snapshot cache is needed for the storage to avoid downloading/uploading chunks too often when
// managing snapshots.
func (storage *WebDAVStorage) IsCacheNeeded() bool { return true }

// If the 'MoveFile' method is implemented.
func (storage *WebDAVStorage) IsMoveFileImplemented() bool { return true }

// If the storage can guarantee strong consistency.
func (storage *WebDAVStorage) IsStrongConsistent() bool { return false }

// If the storage supports fast listing of files names.
func (storage *WebDAVStorage) IsFastListing() bool { return false }

// Enable the test mode.
func (storage *WebDAVStorage) EnableTestMode() {}
