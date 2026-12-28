package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

//go:embed config.example.json
var embeddedDefaultRuntimeConfig []byte

// 所有进程内配置文件读改写共用此锁，避免网页写入与热加载互相覆盖。
// 锁序：runtimeConfigMu -> gatewayConfigMu；调度不持有此锁。
var runtimeConfigMu sync.Mutex
var upstreamConfigMu sync.RWMutex
var statusSnapshotWriteMu sync.Mutex

// 状态快照周期（2026-11-12）。
// 背景：workbuddy-status.json 原每 3 秒重写一次，rclone/Dropbox 的 VFS 写回
// 每次都会取消在途上传，导致该文件几乎从未成功上传（实测 40 分钟 1009 次重写、
// 0 次成功）。周期既保证 monitor/通知的实时性，又给上传留出完成窗口。
// 注意：不在 writeStatusSnapshot 里做全局节流 —— 那会让测试/关键事件互相
// 跳过；只降周期，并把每请求的热路径改为等周期落盘。
// 2026-11-30：改为可配，默认由 20s 调到 60s —— 该文件占挂载层成功上传的 57%
// （30 分钟 93/164 次），降频后写入量约降 38%，缓解 Dropbox 写操作限流。
const statusSnapshotIntervalDefault = 60 * time.Second

// statusSnapshotIntervalNs 保存当前生效周期（纳秒），由 applyRuntimeConfig 按 config.json 的
// status.saveIntervalSeconds 刷新；0 表示尚未初始化，读取方回落到默认值。
var statusSnapshotIntervalNs atomic.Int64

// statusSaveInterval 返回当前生效的状态快照落盘周期。
func statusSaveInterval() time.Duration {
	if ns := statusSnapshotIntervalNs.Load(); ns > 0 {
		return time.Duration(ns)
	}
	return statusSnapshotIntervalDefault
}

// 与运行时状态同步更新，不能仅由扫描协程缓存：网页写入后立即撤回旧文件也必须生效。
var runtimeAppliedHash [32]byte
var runtimeHasAppliedHash bool
var deprecatedPromptCompatibilityPresent atomic.Bool

func parseRuntimeConfig(data []byte) (runtimeFileConfig, error) {
	var c runtimeFileConfig
	if len(bytes.TrimSpace(data)) == 0 || bytes.TrimSpace(data)[0] != '{' {
		return c, errors.New("config.json 必须是 JSON 对象，不能是空文件或 null")
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&c); err != nil {
		return c, err
	}
	if err := ensureJSONEOF(dec); err != nil {
		return c, err
	}
	g, err := normalizeGatewayConfig(c.Gateway)
	if err != nil {
		return c, err
	}
	apiPort := g.APIPort
	if cfg.PortExplicit {
		apiPort = cfg.Port
	}
	if apiPort < 1 || apiPort > 65535 || cfg.WebUI && apiPort == g.WebPort {
		return c, errors.New("API 监听端口无效或与 Web 监听端口冲突")
	}
	if _, err := buildModelAccountRules(c.Models.Accounts); err != nil {
		return c, err
	}
	for _, seconds := range []int{c.Upstream.HeaderTimeoutSeconds, c.Upstream.IdleTimeoutSeconds} {
		if int64(seconds) > int64((1<<63-1)/time.Second) {
			return c, errors.New("upstream 超时秒数过大，超出 time.Duration 可表示范围")
		}
	}
	if mb := c.Upstream.MaxRequestBodyMB; mb < 0 || mb > 1024 {
		return c, errors.New("upstream.maxRequestBodyMB 必须为 0～1024 的整数；0 表示使用默认 32MB")
	}
	// 兼容旧示例同时携带两个空数组，但非空黑白名单不能同时生效。
	if hasModelNames(c.Models.Blocklist) && hasModelNames(c.Models.Allowlist) {
		return c, errors.New("models.allowlist 与 models.blocklist 不能同时非空，请只保留一种模型名单")
	}
	if c.Logs.RetentionDays < 0 || c.Logs.RetentionDays > 36500 {
		return c, gatewayValidationError("logs.retentionDays 必须为 0～36500 的整数；0 表示不自动清理")
	}
	if _, err := normalizeRequestProfile(c.Upstream.RequestProfile); err != nil {
		return c, err
	}
	c.Proxy = normalizeProxyConfig(c.Proxy)
	for i, raw := range c.Proxy.SubscriptionURLs {
		u, err := url.Parse(strings.TrimSpace(raw))
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
			return c, fmt.Errorf("proxy.subscriptionUrls[%d] 必须是有效的 http/https URL", i)
		}
	}
	seenPorts := map[int]bool{}
	for i, port := range c.Proxy.ListenerPorts {
		if port < 1 || port > 65535 {
			return c, fmt.Errorf("proxy.listenerPorts[%d] 端口超出范围", i)
		}
		if seenPorts[port] {
			return c, fmt.Errorf("proxy.listenerPorts 不能包含重复端口")
		}
		seenPorts[port] = true
	}
	for i, raw := range c.Proxy.PreallocatePaths {
		p := strings.TrimSpace(raw)
		if p == "" || p != filepath.Base(p) || !strings.HasPrefix(p, "workbuddy") || !strings.HasSuffix(p, ".json") {
			return c, fmt.Errorf("proxy.preallocatePaths[%d] 必须是 workbuddy*.json 文件名", i)
		}
	}
	if c.Credit.ExpiringDays <= 0 {
		c.Credit.ExpiringDays = 7
	}
	return c, nil
}

func hasModelNames(names []string) bool {
	for _, name := range names {
		if normalizeModelName(name) != "" {
			return true
		}
	}
	return false
}

// ensureRuntimeConfigFile creates a complete default config for a new user and
// adds missing default sections to older configs. Existing values are preserved;
// initialization errors are warnings at startup, not a reason to stop serving.
func ensureRuntimeConfigFile(path string) error {
	info, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return writeNewRuntimeConfig(path)
	}
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("config.json 不是普通文件")
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	var doc map[string]json.RawMessage
	if err := json.Unmarshal(raw, &doc); err != nil || doc == nil {
		return nil // 交给正常配置校验报错；不覆盖半写或非法配置。
	}
	changed := false
	hasKey := func(object map[string]json.RawMessage, name string) bool {
		for k := range object {
			if strings.EqualFold(k, name) {
				return true
			}
		}
		return false
	}
	if !hasKey(doc, "identity") {
		doc["identity"], err = json.Marshal(defaultIdentityConfig())
		if err != nil {
			return err
		}
		changed = true
	} else {
		updated, updateErr := ensureIdentityDefaultReplacements(doc)
		if updateErr != nil {
			return updateErr
		}
		changed = changed || updated
	}
	if !hasKey(doc, "concurrent") {
		doc["concurrent"], _ = json.Marshal(normalizeConcurrentConfig(concurrentFileConfig{}))
		changed = true
	} else {
		for key, value := range doc {
			if !strings.EqualFold(key, "concurrent") {
				continue
			}
			var fields map[string]json.RawMessage
			if json.Unmarshal(value, &fields) != nil || fields == nil {
				break
			}
			if !hasKey(fields, "MaxAcc") {
				fields["MaxAcc"] = json.RawMessage("4")
				changed = true
			}
			if !hasKey(fields, "MaxGlobal") {
				fields["MaxGlobal"] = json.RawMessage("0")
				changed = true
			}
			doc[key], _ = json.Marshal(fields)
			break
		}
	}
	if !hasKey(doc, "upstream") {
		doc["upstream"] = json.RawMessage(`{"emptyResponseRecovery":false}`)
		changed = true
	} else {
		for key, raw := range doc {
			if !strings.EqualFold(key, "upstream") {
				continue
			}
			var fields map[string]json.RawMessage
			if json.Unmarshal(raw, &fields) == nil {
				if fields == nil {
					fields = map[string]json.RawMessage{}
				}
				if !hasKey(fields, "emptyResponseRecovery") {
					fields["emptyResponseRecovery"] = json.RawMessage("false")
					doc[key], _ = json.Marshal(fields)
					changed = true
				}
			}
			break
		}
	}
	if !changed {
		return nil
	}
	updated, err := json.MarshalIndent(doc, "", "  ")
	if err != nil {
		return err
	}
	updated = append(updated, '\n')
	if bytes.Equal(updated, raw) {
		return nil
	}
	temporary := path + ".identity-" + fmt.Sprint(os.Getpid()) + ".tmp"
	fd, err := os.OpenFile(temporary, os.O_WRONLY|os.O_CREATE|os.O_EXCL, info.Mode().Perm())
	if err != nil {
		return err
	}
	defer os.Remove(temporary)
	if _, err := fd.Write(updated); err != nil {
		fd.Close()
		return err
	}
	if err := fd.Sync(); err != nil {
		fd.Close()
		return err
	}
	if err := fd.Close(); err != nil {
		return err
	}
	if err := os.Rename(temporary, path); err != nil {
		return err
	}
	log.Printf("[配置初始化] 已补充缺失默认配置；实验功能 identity.responseRestore 和 upstream.emptyResponseRecovery 缺省补为 false，已有值和其他配置保留，后续修改仍可热加载")
	return nil
}

// ensureIdentityDefaultReplacements upgrades older identities without
// overwriting user-defined values. Missing replacement maps receive the full
// default set because a non-empty custom map disables runtime defaults.
func ensureIdentityDefaultReplacements(doc map[string]json.RawMessage) (bool, error) {
	identityKey := ""
	for key := range doc {
		if strings.EqualFold(key, "identity") {
			identityKey = key
			break
		}
	}
	if identityKey == "" {
		return false, nil
	}
	var identity map[string]json.RawMessage
	if json.Unmarshal(doc[identityKey], &identity) != nil {
		return false, nil
	}
	if identity == nil {
		// A legacy null section already used runtime defaults; persist the same
		// effective defaults so the upgraded configuration is editable as well.
		encoded, err := json.Marshal(defaultIdentityConfig())
		if err != nil {
			return false, err
		}
		doc[identityKey] = encoded
		return true, nil
	}
	changed := false
	hasRestore := false
	for key := range identity {
		if strings.EqualFold(key, "responseRestore") {
			hasRestore = true
			break
		}
	}
	if !hasRestore {
		identity["responseRestore"] = json.RawMessage("false")
		changed = true
	}
	target := "WorkBuddy"
	for key, raw := range identity {
		if strings.EqualFold(key, "target") {
			var configured string
			if json.Unmarshal(raw, &configured) == nil && strings.TrimSpace(configured) != "" {
				target = strings.TrimSpace(configured)
			}
			break
		}
	}
	replacementsKey := ""
	for key := range identity {
		if strings.EqualFold(key, "replacements") {
			replacementsKey = key
			break
		}
	}
	if replacementsKey == "" {
		encoded, err := json.Marshal(defaultIdentityReplacements(target))
		if err != nil {
			return false, err
		}
		identity["replacements"] = encoded
	} else {
		var replacements map[string]string
		if json.Unmarshal(identity[replacementsKey], &replacements) != nil {
			return false, nil // 非法类型交给完整配置校验，不擅自覆盖。
		}
		// A non-empty custom map disables runtime defaults, so merge every missing
		// built-in rule while never overwriting an explicitly customized value.
		defaults := defaultIdentityReplacements(target)
		// Preserve the former configured DSH destination during migration,
		// but persist it as an ordinary editable rule rather than a runtime special case.
		if dshTarget := strings.TrimSpace(replacements["DeepSeek Harness"]); dshTarget != "" {
			defaults[defaultDSHIdentityText] = "You are " + replacements["DeepSeek Harness"]
		}
		if replacements == nil {
			replacements = make(map[string]string, len(defaults))
		}
		updated := false
		for old, newValue := range defaults {
			if _, exists := replacements[old]; !exists {
				replacements[old] = newValue
				updated = true
			}
		}
		if !updated && !changed {
			return false, nil
		}
		encoded, err := json.Marshal(replacements)
		if err != nil {
			return false, err
		}
		identity[replacementsKey] = encoded
	}
	encoded, err := json.Marshal(identity)
	if err != nil {
		return false, err
	}
	doc[identityKey] = encoded
	return true, nil
}

func writeNewRuntimeConfig(path string) error {
	data := append([]byte(nil), embeddedDefaultRuntimeConfig...)
	fd, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if errors.Is(err, os.ErrExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if _, err := fd.Write(data); err != nil {
		fd.Close()
		os.Remove(path)
		return err
	}
	if err := fd.Sync(); err != nil {
		fd.Close()
		return err
	}
	if err := fd.Close(); err != nil {
		return err
	}
	log.Printf("[配置初始化] 已生成默认 config.json")
	return nil
}

func loadRuntimeConfig(path string) error {
	runtimeConfigMu.Lock()
	defer runtimeConfigMu.Unlock()
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		data = []byte("{}")
	} else if err != nil {
		return fmt.Errorf("读取配置文件 %s: %w", path, err)
	}
	c, err := parseRuntimeConfig(data)
	if err != nil {
		return fmt.Errorf("解析配置文件 %s: %w", path, err)
	}
	if err := applyRuntimeConfig(c, false, ""); err != nil {
		return err
	}
	runtimeAppliedHash, runtimeHasAppliedHash = sha256.Sum256(data), true
	return nil
}

// 调用前已完整校验。先准备可失败的资源，再热切换；不打断已有连接/流。
func applyRuntimeConfig(c runtimeFileConfig, hot bool, trace string) error {
	profile, err := normalizeRequestProfile(c.Upstream.RequestProfile)
	if err != nil {
		return err
	}
	if hot {
		g, _ := normalizeGatewayConfig(c.Gateway)
		gatewayConfigMu.Lock()
		if err := applyGatewayListenerPortsLocked(g, trace, func() error {
			return switchDebugLogging(c.Debug.Enabled)
		}); err != nil {
			gatewayConfigMu.Unlock()
			return err
		}
		gatewaySettings = g
		setGatewayKeysLocked(g)
		gatewayConfigMu.Unlock()
	} else if err := applyGatewayConfig(c.Gateway); err != nil {
		return err
	}
	if !hot {
		cfg.DebugEnabled = c.Debug.Enabled // 仅启动时写入 cfg，运行期间由 sink 判断。
	}
	previousFull := debugFullRequests.Swap(c.Debug.FullRequests)
	if previousFull != c.Debug.FullRequests || !hot && c.Debug.FullRequests {
		log.Printf("[完整请求日志] traceId=%s 配置开启=%t 调试日志开启=%t 说明=仅模型API；入站与实际出站请求完整记录到debug日志，已知凭据脱敏，提示词代码与图片仍属敏感数据；无次数和时长限制，请排障后关闭",
			trace, c.Debug.FullRequests, c.Debug.Enabled)
	}
	setModelFilter(c.Models.Blocklist, c.Models.Allowlist)
	_ = setModelAccountFilter(c.Models.Accounts)
	setSystemPromptConfig(c.SystemPrompt.Fallback, c.SystemPrompt.Force)
	setIdentityConfig(c.Identity)
	deprecatedPromptCompatibilityPresent.Store(len(c.DeprecatedPromptCompatibility) > 0)
	modelConcurrency.configure(c.Concurrent)
	logConcurrentConfig(trace)
	logIdentityRuntimeConfig(trace)
	previousProfile := officialRequests.Load()
	setRequestProfile(profile)
	emptyResponseRecovery.Store(c.Upstream.EmptyResponseRecovery)
	log.Printf("[空正文恢复配置] traceId=%s 实验功能=true 启用=%t 说明=默认关闭；开启后同账号同模型最多关思考重发一次，可能额外计费；首段正文出现前缓冲推理文本",
		trace, c.Upstream.EmptyResponseRecovery)
	// 未配置 upstream.requestProfile 时会回退 legacy，出站请求体因此不压缩。
	// 该回退此前是静默的：升级后只能从「请求体没变小」间接推断，故启动时无条件打印一次。
	profileSource := "config.json upstream.requestProfile"
	if c.Upstream.RequestProfile == "" {
		profileSource = "缺省：config.json 未提供 upstream.requestProfile"
	}
	switch {
	case !hot:
		log.Printf("[出站兼容配置] traceId=%s profile=%s 来源=%s 结果=已应用 说明=legacy 不压缩出站请求体，official 启用出站 gzip 与桌面端指纹；只影响后续模型请求，不修改登录与凭据",
			trace, profile, profileSource)
	case previousProfile != officialRequests.Load():
		log.Printf("[出站兼容配置] traceId=%s profile=%s 结果=已应用 说明=只影响后续模型请求，正在执行的请求沿用原快照，不修改登录和凭据", trace, profile)
	}
	logRetentionDays.Store(int64(c.Logs.RetentionDays))

	// 状态快照落盘周期：默认 60s，可由 status.saveIntervalSeconds 覆盖（5–600）。
	// 下限 5s —— 低于此值会重现 2026-11-12「3s 重写、0 次上传成功」的上传饥饿。
	statusInterval := int(statusSnapshotIntervalDefault / time.Second)
	if n := c.Status.SaveIntervalSeconds; n != nil && *n > 0 {
		statusInterval = *n
	}
	if statusInterval < 5 {
		statusInterval = 5
	}
	if statusInterval > 600 {
		statusInterval = 600
	}
	statusSnapshotIntervalNs.Store(int64(statusInterval) * int64(time.Second))
	header, idle, retries := upstreamHeaderTimeoutDefault, upstreamIdleTimeoutDefault, upstreamTransientRetriesDefault
	if n := c.Upstream.HeaderTimeoutSeconds; n > 0 {
		header = time.Duration(n) * time.Second
	}
	if n := c.Upstream.IdleTimeoutSeconds; n > 0 {
		idle = time.Duration(n) * time.Second
	}
	if n := c.Upstream.TransientRetries; n != nil && *n >= 0 {
		retries = *n
	}
	keepalive := streamKeepaliveDefault
	if n := c.Upstream.StreamKeepaliveSeconds; n > 0 {
		keepalive = time.Duration(n) * time.Second
	}
	firstByteRetry := enableFirstByteRetryDefault
	if n := c.Upstream.EnableFirstByteRetry; n != nil {
		firstByteRetry = *n
	}
	upstreamConfigMu.Lock()
	upstreamHeaderTimeout, upstreamIdleTimeout, upstreamTransientRetries = header, idle, retries
	streamKeepalive = keepalive
	enableFirstByteRetry = firstByteRetry
	requestBodyMB := defaultModelRequestBodyMB
	if n := c.Upstream.MaxRequestBodyMB; n > 0 {
		requestBodyMB = n
	}
	modelRequestBodyMaxBytes = int64(requestBodyMB) << 20
	upstreamConfigMu.Unlock()
	// --- fork 专有段：以下是 fork 自身能力的装载，上游没有对应逻辑 ---
	// 5 小时窗口主动触发 + 主动探测调度（默认开启，缺失字段回落默认值）。
	setWarmup(c.Warmup)
	setProbeSchedule(c.Probe.Schedule)
	// v6 站点路由（价格驱动）。
	setRouting(c.Routing)
	// 仅使用快过期积分（默认关闭）。
	setCreditPolicy(c.Credit)
	// 事件告警（默认关闭）。
	setNotify(c.Notify)
	// 日志目录（fork 可配置，区别于上游写死的 logDir 常量）与数据目录。
	// ⚠️ 仅在冷加载时生效：目录切换需要 chdir，热加载改目录会导致新文件
	// 写到新目录、正在写入的旧文件留在原地，语义混乱。
	if !hot {
		logKeep := -1
		if c.Log.KeepDays != nil {
			logKeep = *c.Log.KeepDays
		}
		setLogConfig(c.Log.Dir, logKeep)
		setDataDir(c.Data.Dir)
	}
	// Relative proxy.stateFile is resolved against data.dir, so configure it
	// after the cold-start data directory has been installed.
	setProxyConfig(c.Proxy)
	// 响应头先行宽限期：未配置用默认 30s，显式 0 完全禁用（回到旧行为）。
	grace := upstreamEarlyFlushGraceDefault
	if n := c.Upstream.EarlyFlushGraceSeconds; n != nil && *n >= 0 {
		grace = time.Duration(*n) * time.Second
	}
	upstreamConfigMu.Lock()
	upstreamEarlyFlushGrace = grace
	upstreamConfigMu.Unlock()
	// 上游风控限制（11140）换号上限：默认 0=命中即停（推荐，防止连坐扩大封禁）。
	rotate := 0
	if n := c.Upstream.Restricted403RotateMax; n != nil && *n >= 0 {
		rotate = *n
	}
	upstreamConfigMu.Lock()
	restricted403RotateMax = rotate
	// 受限窗口（11140 完全暂停时长）：缺省/非法值回落 2h 社区默认；显式配置
	// 覆盖（生产 72h）。0/负值不采纳——完全关闭受限窗口等于把封禁账号放回池子。
	restrictedWindow = restrictedDefaultWindow
	if n := c.Upstream.RestrictedWindowHours; n != nil && *n > 0 && *n <= 24*30 {
		restrictedWindow = time.Duration(*n) * time.Hour
	}
	// 设备令牌全局兑底 + 出站节奏窗口（11140 加固）：默认全关（保持旧行为），
	// 由 config.json 的 upstream 段显式启用。deviceToken 只透传真实值，绝不生成。
	deviceTokenDefault = strings.TrimSpace(c.Upstream.DeviceToken)
	upstreamConfigMu.Unlock()
	setPaceConfig(
		paceSetting{
			secondsDuration(c.Upstream.RotationPaceMinSeconds),
			secondsDuration(c.Upstream.RotationPaceMaxSeconds),
		},
		paceSetting{
			secondsDuration(c.Upstream.BackgroundTaskGapMinSeconds),
			secondsDuration(c.Upstream.BackgroundTaskGapMaxSeconds),
		},
	)
	// 会话亲和（前缀缓存分区键）：缺省开启，显式 false 关闭。热加载即时生效，
	// 无需重启即可回滚到「每请求新 UUID」的旧行为。
	affinity := true
	if c.Upstream.ConversationAffinityEnabled != nil {
		affinity = *c.Upstream.ConversationAffinityEnabled
	}
	conversationAffinityEnabled.Store(affinity)
	// 账号亲和：缺省开启，显式 false 关闭。同样热加载即时生效。
	accountAffinity := true
	if c.Upstream.AccountAffinityEnabled != nil {
		accountAffinity = *c.Upstream.AccountAffinityEnabled
	}
	accountAffinityEnabled.Store(accountAffinity)
	// 签到 / Buddy 旅行 / 成长任务开关：省略字段恢复默认开启，显式 false 关闭。
	// 六个开关必须一起重置 —— 漏掉任何一个，配置里省略该字段时都会沿上一次
	// 加载的残留值，而不是回到默认开启。
	cnCheckinEnabled, cnTravelEnabled, intlCheckinEnabled = true, true, true
	cnGrowthEnabled = true
	cnMakeupEnabled = true
	intlCheckinDedupe = true
	if c.Checkin.CN.Enabled != nil {
		cnCheckinEnabled = *c.Checkin.CN.Enabled
	}
	if c.Checkin.CN.Travel != nil {
		cnTravelEnabled = *c.Checkin.CN.Travel
	}
	if c.Checkin.CN.Growth != nil {
		cnGrowthEnabled = *c.Checkin.CN.Growth
	}
	if c.Checkin.CN.Makeup != nil {
		cnMakeupEnabled = *c.Checkin.CN.Makeup
	}
	if c.Checkin.Intl.Enabled != nil {
		intlCheckinEnabled = *c.Checkin.Intl.Enabled
	}
	if c.Checkin.Intl.Dedupe != nil {
		intlCheckinDedupe = *c.Checkin.Intl.Dedupe
	}
	if hot {
		log.Printf("[配置热加载] traceId=%s 结果=成功 模型黑名单=%d 模型白名单=%d 账号规则=%d 调试日志=%t 日志保留天数=%d 响应头超时=%v 流空闲超时=%v 重试次数=%d 流心跳=%v 首字节重放=%t 实际API端口=%d 实际Web端口=%d 说明=后续请求使用新配置，凭据及历史账本保留；监听端口已热切换",
			trace, len(c.Models.Blocklist), len(c.Models.Allowlist), len(c.Models.Accounts), c.Debug.Enabled, c.Logs.RetentionDays, header, idle, retries, keepalive, firstByteRetry, cfg.Port, cfg.WebPort)
	}
	return nil
}

// 启动日志初始化后再记录一次，确保废弃字段提示与热加载结果一样落盘。
// 不记录替换词正文，避免把旧配置中的私密文本写入普通日志。
func logIdentityRuntimeConfig(trace string) {
	enabled, target, rules := identitySettingsSummary()
	literal, wildcard, invalid := identityRuleDetails()
	settings := identitySnapshot()
	log.Printf("[响应身份还原配置] traceId=%s 实验功能=true 配置开关=%t 实际启用=%t 说明=默认false；升级仅补充缺失开关；仅明确且唯一的身份声明可还原，URL和文件路径保留，已有请求保持原计划",
		trace, settings.responseRestore, settings.enabled && settings.responseRestore)
	log.Printf("[身份替换配置] traceId=%s 启用=%t 目标=%s 规则数=%d 字面规则=%d 首位通配规则=%d 忽略非法规则=%d 说明=所有文字替换均按identity.replacements执行；仅处理system/developer/assistant文本；热加载只影响后续请求",
		trace, enabled, target, rules, literal, wildcard, invalid)
	if invalid > 0 {
		log.Printf("[替换规则告警] traceId=%s 忽略条数=%d 原因=空键或非法通配边界 说明=通配仅支持一个(.*)，必须有非空首尾文本且不得跨行；其他有效规则仍生效，未记录规则正文",
			trace, invalid)
	}
	if deprecatedPromptCompatibilityPresent.Load() {
		log.Printf("[废弃配置] traceId=%s 字段=promptCompatibility 结果=已忽略 说明=重复替换模块已移除；请将需要保留的规则配置在 identity.replacements 中，确认后可删除旧字段；未记录旧规则正文",
			trace)
	}
}

func upstreamSettings() (time.Duration, time.Duration, int) {
	upstreamConfigMu.RLock()
	defer upstreamConfigMu.RUnlock()
	return upstreamHeaderTimeout, upstreamIdleTimeout, upstreamTransientRetries
}

func currentIdleTimeout() time.Duration {
	_, idle, _ := upstreamSettings()
	return idle
}

// currentStreamKeepalive 返回当前流式心跳间隔（0 表示关闭）。
func currentStreamKeepalive() time.Duration {
	upstreamConfigMu.RLock()
	defer upstreamConfigMu.RUnlock()
	return streamKeepalive
}

// currentFirstByteRetry 返回当前首字节前重放开关。
func currentFirstByteRetry() bool {
	upstreamConfigMu.RLock()
	defer upstreamConfigMu.RUnlock()
	return enableFirstByteRetry
}

func switchDebugLogging(enabled bool) error {
	debugSinkMu.Lock()
	defer debugSinkMu.Unlock()
	if enabled == (debugSink != nil) {
		return nil
	}
	if enabled {
		f, err := newDailyLogWriter("debug", ".jsonl")
		if err != nil {
			return err
		}
		debugSink = &debugJSONSink{writer: f, closer: f}
	} else {
		sink := debugSink
		debugSink = nil
		sink.mu.Lock()
		if sink.closer != nil {
			_ = sink.closer.Close()
		}
		sink.mu.Unlock()
	}
	return nil
}

// 根据内容摘要检测变化，避免相同大小/相同时间戳的编辑被漏掉。
// 缺失/半写/错误配置保留上一份有效配置；同一坏内容只告警一次。
type runtimeConfigWatcher struct {
	failed    [32]byte
	hasFailed bool
	lastError error
}

func (watcher *runtimeConfigWatcher) reload() bool {
	watcher.lastError = nil
	runtimeConfigMu.Lock()
	defer runtimeConfigMu.Unlock()
	data, err := os.ReadFile(runtimeConfigFile)
	sum := sha256.Sum256(data)
	if err != nil {
		watcher.lastError = err
		sum = sha256.Sum256([]byte(err.Error()))
	}
	if err == nil && runtimeHasAppliedHash && runtimeAppliedHash == sum {
		watcher.hasFailed = false
		return false
	}
	trace := newTraceID()
	var c runtimeFileConfig
	if err == nil {
		c, err = parseRuntimeConfig(data)
	}
	if err == nil {
		err = applyRuntimeConfig(c, true, trace)
	}
	if err != nil {
		if !watcher.hasFailed || watcher.failed != sum {
			log.Printf("[配置热加载] traceId=%s 结果=拒绝 原因=%s 业务影响=配置未切换，保留上一份有效配置；请修正文件后再保存", trace, safeDebugError(err))
		}
		watcher.lastError = err
		watcher.failed, watcher.hasFailed = sum, true
		return false
	}
	runtimeAppliedHash, runtimeHasAppliedHash, watcher.hasFailed = sum, true, false
	return true
}

func runtimeConfigLoop(ctx context.Context) {
	watcher := runtimeConfigWatcher{}
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	var lastLogged time.Time
	var previousStatus string
	logScheduledTask("config_reload", "scheduled", "", newTraceID(), time.Time{}, time.Now().Add(time.Second), "")
	if logRetentionDays.Load() == 0 {
		logScheduledTask("log_cleanup", "disabled", "disabled", newTraceID(), time.Time{}, time.Time{}, "保留天数为0，不自动清理")
	}
	for {
		select {
		case <-ctx.Done():
			return
		case tick := <-ticker.C:
			next := tick.Add(time.Second)
			started := time.Now()
			changed := watcher.reload()
			status, detail := "success", "检查完成，配置没有变化"
			if changed {
				detail = "新配置已校验并应用"
			}
			if watcher.lastError != nil {
				status, detail = "failed", safeDebugError(watcher.lastError)
			}
			logFrequentTask("config_reload", status, detail, started, next, &lastLogged, &previousStatus, changed)
			scheduledLogCleanup(time.Now())
		}
	}
}

// Transport 不可在活跃请求期间原地改字段。仅超时变化时克隆，
// 新请求用新 Transport；旧流继续读取，闲置连接回收。
type hotConfigTransport struct {
	mu        sync.Mutex
	transport *http.Transport
}

func (t *hotConfigTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	header, _, _ := upstreamSettings()
	t.mu.Lock()
	if t.transport.ResponseHeaderTimeout != header {
		old := t.transport
		t.transport = old.Clone()
		t.transport.ResponseHeaderTimeout = header
		old.CloseIdleConnections()
	}
	current := t.transport
	t.mu.Unlock()
	return current.RoundTrip(r)
}

func (t *hotConfigTransport) CloseIdleConnections() {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.transport.CloseIdleConnections()
}
