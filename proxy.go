package main

// proxy.go 将现有 mihomo 监听池接入账号级请求路由。
// 订阅抓取、节点健康检查与 listener 生成由 workbuddy-proxy-manager.py 负责；
// 网关只消费原子写入的状态文件，并依据 X-User-Id / bearer / refresh token
// 将登录、刷新、额度、签到、探测和模型请求送到同一账号的独立出口。

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/http/cookiejar"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

type proxyFileConfig struct {
	Enabled            bool     `json:"enabled"`
	StateFile          string   `json:"stateFile"`
	SubscriptionURLs   []string `json:"subscriptionUrls"`
	ListenerPorts      []int    `json:"listenerPorts"`
	PreallocatePaths   []string `json:"preallocatePaths"`
	PauseWithoutProxy  *bool    `json:"pauseWithoutProxy"`
	SerialFallback     *bool    `json:"serialFallback"`
	StateMaxAgeSeconds int      `json:"stateMaxAgeSeconds"`
}

type proxyStateFile struct {
	Schema      int               `json:"schema"`
	UpdatedAt   int64             `json:"updatedAt"`
	Enabled     bool              `json:"enabled"`
	Mode        string            `json:"mode"` // disabled | proxy | serial
	Assignments map[string]string `json:"assignments,omitempty"`
	Paused      map[string]string `json:"paused,omitempty"`
	SerialPath  string            `json:"serialPath,omitempty"`
	Available   int               `json:"available"`
	Requested   int               `json:"requested"`
	Error       string            `json:"error,omitempty"`
}

var (
	proxyConfigMu sync.RWMutex
	proxyConfig   proxyFileConfig
	proxyStateMu  sync.RWMutex
	proxyState    proxyStateFile
	proxyStateFP  string

	proxyClients  sync.Map // normalized proxy URL -> *http.Client
	proxyErrorsMu sync.Mutex
	proxyErrors   = map[string]bool{}

	// no-node fallback: account requests are sent one at a time. The account
	// selection layer already uses expiringFirst; routing.go additionally puts
	// confirmed quota/plan expiry before token expiry in this mode.
	proxySerialGate = make(chan struct{}, 1)
)

func normalizeProxyConfig(c proxyFileConfig) proxyFileConfig {
	if strings.TrimSpace(c.StateFile) == "" {
		c.StateFile = "workbuddy-proxy-state.json"
	}
	if c.StateMaxAgeSeconds <= 0 {
		c.StateMaxAgeSeconds = 300
	}
	if c.PauseWithoutProxy == nil {
		v := true
		c.PauseWithoutProxy = &v
	}
	if c.SerialFallback == nil {
		v := true
		c.SerialFallback = &v
	}
	return c
}

func setProxyConfig(c proxyFileConfig) {
	c = normalizeProxyConfig(c)
	proxyConfigMu.Lock()
	proxyConfig = c
	proxyConfigMu.Unlock()
	proxyReloadState(true)
}

func currentProxyConfig() proxyFileConfig {
	proxyConfigMu.RLock()
	defer proxyConfigMu.RUnlock()
	return proxyConfig
}

func proxyConfigEnabled() bool { return currentProxyConfig().Enabled }

func proxyPauseWithoutProxy() bool {
	c := currentProxyConfig()
	return c.PauseWithoutProxy == nil || *c.PauseWithoutProxy
}

func proxySerialFallbackEnabled() bool {
	c := currentProxyConfig()
	return c.SerialFallback == nil || *c.SerialFallback
}

// Relative state paths live beside credentials when data.dir is configured.
func proxyStatePath() string {
	c := currentProxyConfig()
	p := strings.TrimSpace(c.StateFile)
	if p == "" {
		p = "workbuddy-proxy-state.json"
	}
	if filepath.IsAbs(p) {
		return filepath.Clean(p)
	}
	if dir := currentDataDir(); dir != "" {
		return filepath.Join(dir, p)
	}
	return filepath.Clean(p)
}

func proxyReloadState(force bool) {
	path := proxyStatePath()
	st, err := os.Stat(path)
	if err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			log.Printf("[Proxy] 读取状态文件失败 path=%s err=%v", path, err)
		}
		proxyStateMu.Lock()
		proxyState = proxyStateFile{}
		proxyStateFP = ""
		proxyStateMu.Unlock()
		return
	}
	fp := fmt.Sprintf("%d:%d", st.ModTime().UnixNano(), st.Size())
	proxyStateMu.RLock()
	unchanged := !force && proxyStateFP == fp
	proxyStateMu.RUnlock()
	if unchanged {
		return
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return
	}
	var next proxyStateFile
	if err := json.Unmarshal(data, &next); err != nil {
		log.Printf("[Proxy] 代理状态 JSON 无法解析 path=%s err=%v", path, err)
		return
	}
	if next.Assignments == nil {
		next.Assignments = map[string]string{}
	}
	if next.Paused == nil {
		next.Paused = map[string]string{}
	}
	proxyStateMu.Lock()
	proxyState, proxyStateFP = next, fp
	proxyStateMu.Unlock()
	log.Printf("[Proxy] 状态已加载 mode=%s available=%d requested=%d assignments=%d paused=%d", next.Mode, next.Available, next.Requested, len(next.Assignments), len(next.Paused))
}

func proxyStateSnapshot() proxyStateFile {
	proxyReloadState(false)
	proxyStateMu.RLock()
	defer proxyStateMu.RUnlock()
	return proxyState
}

func proxyStateFresh(st proxyStateFile) bool {
	if st.UpdatedAt <= 0 {
		return false
	}
	maxAge := currentProxyConfig().StateMaxAgeSeconds
	if maxAge <= 0 {
		maxAge = 300
	}
	return time.Now().Unix()-st.UpdatedAt <= int64(maxAge)
}

func proxyAssignmentForPath(path string) string {
	st := proxyStateSnapshot()
	if !proxyStateFresh(st) {
		return ""
	}
	if p := strings.TrimSpace(st.Assignments[path]); p != "" {
		return p
	}
	return strings.TrimSpace(st.Assignments[filepath.Base(path)])
}

func proxyURLForUID(uid string) string {
	uid = strings.TrimSpace(uid)
	if uid == "" || !proxyConfigEnabled() {
		return ""
	}
	st := proxyStateSnapshot()
	if !proxyStateFresh(st) {
		return ""
	}
	return strings.TrimSpace(st.Assignments["uid:"+uid])
}

func proxyURLForPath(path string) string {
	if !proxyConfigEnabled() {
		return ""
	}
	return proxyAssignmentForPath(path)
}

func proxyURLForAuth(sa *StoredAuth) string {
	if sa == nil || !proxyConfigEnabled() {
		return ""
	}
	return proxyURLForUID(sa.Account.UID)
}

func proxyURLForAccount(acc *Account) string {
	if acc == nil {
		return ""
	}
	if p := proxyURLForPath(acc.Path); p != "" {
		return p
	}
	if acc.Auth != nil {
		return proxyURLForAuth(acc.Auth)
	}
	return ""
}

func proxyPausedForPath(path string) bool {
	if !proxyConfigEnabled() || !proxyPauseWithoutProxy() {
		return false
	}
	st := proxyStateSnapshot()
	if !proxyStateFresh(st) || st.Mode != "proxy" {
		return false // serial mode is the documented zero-node fallback.
	}
	if _, ok := st.Paused[path]; ok {
		return true
	}
	_, ok := st.Paused[filepath.Base(path)]
	return ok
}

func proxyPausedForAccount(acc *Account) bool {
	if acc == nil || acc.Disabled || acc.Auth == nil || !proxyConfigEnabled() || !proxyPauseWithoutProxy() {
		return false
	}
	st := proxyStateSnapshot()
	if !proxyStateFresh(st) || st.Mode != "proxy" {
		return false
	}
	if proxyPausedForPath(acc.Path) {
		return true
	}
	if acc.Auth != nil {
		if _, ok := st.Paused["uid:"+acc.Auth.Account.UID]; ok {
			return true
		}
		// A UID assignment remains authoritative if the login flow renamed the
		// credential file after QR authorization completed.
		if proxyURLForUID(acc.Auth.Account.UID) != "" {
			return false
		}
	}
	// Fail closed in proxy mode: an account absent from assignments is an
	// unassigned account, even if a manager crash omitted the paused map.
	return proxyURLForPath(acc.Path) == ""
}

type proxyRejectTransport struct{ err error }

func (t proxyRejectTransport) RoundTrip(*http.Request) (*http.Response, error) {
	return nil, t.err
}

func newHTTPClientForProxy(proxyURL string) (*http.Client, error) {
	jar, _ := cookiejar.New(nil)
	headerTimeout, _, _ := upstreamSettings()
	transport := &http.Transport{
		MaxIdleConns:          50,
		IdleConnTimeout:       90 * time.Second,
		MaxIdleConnsPerHost:   10,
		TLSClientConfig:       &tls.Config{InsecureSkipVerify: false},
		ResponseHeaderTimeout: headerTimeout,
	}
	if strings.TrimSpace(proxyURL) != "" {
		u, err := url.Parse(strings.TrimSpace(proxyURL))
		if err != nil || u.Scheme == "" || u.Host == "" {
			if err == nil {
				err = errors.New("代理 URL 缺少 scheme 或 host")
			}
			return nil, fmt.Errorf("无效代理地址 %q: %w", proxyURL, err)
		}
		transport.Proxy = http.ProxyURL(u)
	}
	return &http.Client{Transport: &hotConfigTransport{transport: transport}, Jar: jar}, nil
}

func httpClientForProxy(proxyURL string) *http.Client {
	proxyURL = strings.TrimSpace(proxyURL)
	if proxyURL == "" {
		return cfg.HttpClient
	}
	if v, ok := proxyClients.Load(proxyURL); ok {
		return v.(*http.Client)
	}
	client, err := newHTTPClientForProxy(proxyURL)
	if err != nil {
		proxyErrorsMu.Lock()
		if !proxyErrors[proxyURL] {
			log.Printf("[Proxy] 无法创建账号代理，拒绝回落默认出口 err=%v", err)
			proxyErrors[proxyURL] = true
		}
		proxyErrorsMu.Unlock()
		return &http.Client{Transport: proxyRejectTransport{err: err}}
	}
	actual, _ := proxyClients.LoadOrStore(proxyURL, client)
	return actual.(*http.Client)
}

func proxyTransportForURL(proxyURL string) (http.RoundTripper, error) {
	proxyURL = strings.TrimSpace(proxyURL)
	if proxyURL == "" {
		return nil, nil
	}
	if v, ok := proxyClients.Load(proxyURL); ok {
		return v.(*http.Client).Transport, nil
	}
	client, err := newHTTPClientForProxy(proxyURL)
	if err != nil {
		proxyErrorsMu.Lock()
		if !proxyErrors[proxyURL] {
			log.Printf("[Proxy] 无法创建账号代理，拒绝走默认出口 err=%v", err)
			proxyErrors[proxyURL] = true
		}
		proxyErrorsMu.Unlock()
		return nil, err
	}
	actual, _ := proxyClients.LoadOrStore(proxyURL, client)
	return actual.(*http.Client).Transport, nil
}

// Login has no account token yet, so its target credential path selects the port.
func httpClientForPath(path string) *http.Client { return httpClientForProxy(proxyURLForPath(path)) }
func httpClientForAccount(acc *Account) *http.Client {
	return httpClientForProxy(proxyURLForAccount(acc))
}
func httpClientForAuth(sa *StoredAuth) *http.Client { return httpClientForProxy(proxyURLForAuth(sa)) }

func proxyIdentityFromRequest(r *http.Request) (path, uid string) {
	if r == nil {
		return "", ""
	}
	uid = strings.TrimSpace(r.Header.Get("X-User-Id"))
	access := strings.TrimSpace(strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer "))
	refresh := strings.TrimSpace(r.Header.Get("X-Refresh-Token"))
	accountMu.Lock()
	defer accountMu.Unlock()
	for _, acc := range accounts {
		if acc == nil || acc.Auth == nil {
			continue
		}
		if uid != "" && acc.Auth.Account.UID == uid {
			return acc.Path, uid
		}
		if access != "" && acc.Auth.Auth.AccessToken == access {
			return acc.Path, acc.Auth.Account.UID
		}
		if refresh != "" && acc.Auth.Auth.RefreshToken == refresh {
			return acc.Path, acc.Auth.Account.UID
		}
	}
	return "", uid
}

func proxyURLForRequest(r *http.Request) string {
	if !proxyConfigEnabled() {
		return ""
	}
	path, uid := proxyIdentityFromRequest(r)
	if path != "" {
		return proxyURLForPath(path)
	}
	return proxyURLForUID(uid)
}

func proxyRequestDenied(r *http.Request) bool {
	if !proxyConfigEnabled() || !proxyPauseWithoutProxy() {
		return false
	}
	st := proxyStateSnapshot()
	if !proxyStateFresh(st) || st.Mode != "proxy" {
		return false
	}
	path, uid := proxyIdentityFromRequest(r)
	if path != "" {
		if proxyPausedForPath(path) {
			return true
		}
		return proxyURLForPath(path) == "" && proxyURLForUID(uid) == ""
	}
	if uid != "" {
		if _, ok := st.Paused["uid:"+uid]; ok {
			return true
		}
		return proxyURLForUID(uid) == ""
	}
	return false
}

func proxySerialRequired() bool {
	if !proxyConfigEnabled() || !proxySerialFallbackEnabled() {
		return false
	}
	st := proxyStateSnapshot()
	return !proxyStateFresh(st) || st.Mode == "serial"
}

func acquireProxySerial(ctx context.Context) error {
	select {
	case proxySerialGate <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func releaseProxySerial() {
	select {
	case <-proxySerialGate:
	default:
	}
}

type proxySerialBody struct {
	body httpReadCloser
	once sync.Once
}

type httpReadCloser interface {
	io.Reader
	io.Closer
}

func (b *proxySerialBody) Read(p []byte) (int, error) {
	n, err := b.body.Read(p)
	if err == io.EOF {
		b.once.Do(releaseProxySerial)
	}
	return n, err
}
func (b *proxySerialBody) Close() error {
	err := b.body.Close()
	b.once.Do(releaseProxySerial)
	return err
}

type proxyRoutingTransport struct{ base http.RoundTripper }

func (t *proxyRoutingTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	if proxyRequestDenied(r) {
		return nil, fmt.Errorf("账号因独立代理出口不足已暂停")
	}
	path, uid := proxyIdentityFromRequest(r)
	serial := proxySerialRequired() && (path != "" || uid != "")
	if serial {
		if err := acquireProxySerial(r.Context()); err != nil {
			return nil, err
		}
	}
	rt := t.base
	if proxyURL := proxyURLForRequest(r); proxyURL != "" {
		candidate, err := proxyTransportForURL(proxyURL)
		if err != nil {
			if serial {
				releaseProxySerial()
			}
			return nil, fmt.Errorf("创建账号出口代理失败：%w", err)
		}
		if candidate == nil {
			if serial {
				releaseProxySerial()
			}
			return nil, fmt.Errorf("账号出口代理为空，拒绝直连回退")
		}
		rt = candidate
	}
	resp, err := rt.RoundTrip(r)
	if err != nil {
		if serial {
			releaseProxySerial()
		}
		return nil, err
	}
	if serial && resp.Body != nil {
		resp.Body = &proxySerialBody{body: resp.Body}
	} else if serial {
		releaseProxySerial()
	}
	return resp, nil
}

func (t *proxyRoutingTransport) CloseIdleConnections() {
	if closer, ok := t.base.(interface{ CloseIdleConnections() }); ok {
		closer.CloseIdleConnections()
	}
	proxyClients.Range(func(_, value any) bool {
		if client, ok := value.(*http.Client); ok {
			client.CloseIdleConnections()
		}
		return true
	})
}
