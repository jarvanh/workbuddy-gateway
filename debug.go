package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
)

const runtimeConfigFile = "config.json"

// 管理页从 gateway 日志聚合任务；低频的主动续期完成事件额外保留最近一条。
func logScheduledTask(task, phase, status, trace string, started, next time.Time, detail string) {
	record := scheduledTaskEvent{Task: task, Phase: phase, Status: status, Trace: trace,
		PID: os.Getpid(), At: time.Now().UnixMilli(), Detail: detail}
	if !started.IsZero() {
		record.StartedAt = started.UnixMilli()
	}
	if !next.IsZero() {
		record.NextAt = next.UnixMilli()
	}
	raw, _ := json.Marshal(record)
	log.Printf("[定时任务] %s", raw)
	if task == "keepalive" && phase == "completed" {
		saveKeepaliveResult(record)
	}
}

func startScheduledTask(task string, next time.Time) (string, time.Time) {
	trace, started := newTraceID(), time.Now()
	logScheduledTask(task, "started", "running", trace, started, next, "")
	return trace, started
}

// 高频本地检查每分钟记录最近一次执行，状态变化/实际变更立即记录，避免日志按秒膨胀。
func logFrequentTask(task, status, detail string, started, next time.Time, last *time.Time, previous *string, changed bool) {
	if shouldLogFrequentTask(status, last, previous, changed) {
		logScheduledTask(task, "completed", status, newTraceID(), started, next, detail)
	}
}

func shouldLogFrequentTask(status string, last *time.Time, previous *string, changed bool) bool {
	now := time.Now()
	due := last.IsZero() || now.Sub(*last) >= time.Minute || *previous != status || changed
	if due {
		*last = now
	}
	*previous = status
	return due
}

type runtimeFileConfig struct {
	Gateway gatewayFileConfig `json:"gateway"`
	// SystemPrompt 控制保底文本及实验性全局强制文本（后置于 system 末尾）。空值均保持旧行为。
	SystemPrompt struct {
		Fallback string `json:"fallback"`
		Force    string `json:"force"`
	} `json:"systemPrompt"`
	// Identity 控制 system/developer/assistant 中所有配置文字替换。
	// 省略时使用内置 WorkBuddy 展示名及默认文本规则。
	Identity runtimeIdentityConfig `json:"identity"`
	// 仅接受 v1.14.40 曾写入的旧字段，避免升级时因未知字段无法启动。
	// 不解析或执行其中规则；新的文本替换统一由 Identity 控制。
	DeprecatedPromptCompatibility json.RawMessage      `json:"promptCompatibility,omitempty"`
	Concurrent                    concurrentFileConfig `json:"concurrent"`
	Proxy                         proxyFileConfig      `json:"proxy"`
	Debug                         debugFileConfig      `json:"debug"`
	Logs                          struct {
		RetentionDays int `json:"retentionDays"` // 0 保留全部；正数保留含今天在内的 N 个日历日。
	} `json:"logs"`
	// Status 段可选，控制 monitor 状态快照（workbuddy-status.json）的落盘节奏。
	// 该文件位于 /dropbox（rclone 挂载）上，写入过频会取消在途上传并触发 Dropbox 限流。
	Status struct {
		// SaveIntervalSeconds：落盘周期（秒）。省略或 <=0 用默认 60；有效范围 5–600。
		SaveIntervalSeconds *int `json:"saveIntervalSeconds"`
	} `json:"status"`
	// Upstream 段可选，用于按网络状况调整上游超时（单位秒，<=0 或省略表示用默认值）。
	Upstream struct {
		// RequestProfile: legacy（省略/空值）保留旧行为；official 使用已抓取的国内桌面兼容参数。
		RequestProfile string `json:"requestProfile"`
		// HeaderTimeoutSeconds：请求发送完成 → 收到响应头的等待上限。
		HeaderTimeoutSeconds int `json:"headerTimeoutSeconds"`
		// IdleTimeoutSeconds：流式响应体的空闲读超时（持续有数据则不超时）。
		IdleTimeoutSeconds int `json:"idleTimeoutSeconds"`
		// MaxRequestBodyMB：模型 API 入站请求体上限（MB）。省略或 <=0 使用默认 32MB；
		// 超过上限直接返回 413，避免无上限 io.ReadAll 被超大请求拖垮内存。
		MaxRequestBodyMB int `json:"maxRequestBodyMB"`
		// TransientRetries：请求体发送阶段遇到瞬时网络错误的额外重试次数。
		// 用指针区分「未配置」（用默认值）与「显式设为 0」（禁用重试）。
		TransientRetries *int `json:"transientRetries"`
		// EarlyFlushGraceSeconds：流式「响应头先行」宽限期（秒）。宽限期内失败
		// 保持真实 HTTP 状态码；超期提前下发 200+SSE 头规避 CDN 524。指针区分
		// 「未配置」（默认 30s）与「显式设为 0」（完全禁用，回到旧行为）。
		EarlyFlushGraceSeconds *int `json:"earlyFlushGraceSeconds"`
		// StreamKeepaliveSeconds：等待上游首字节期间的 SSE 注释间隔；<=0 或省略用默认值。
		StreamKeepaliveSeconds int `json:"streamKeepaliveSeconds"`
		// EnableFirstByteRetry：是否允许首字节前对瞬时网络中断安全重放一次。
		// 指针区分「未配置」（默认开启）与显式 false（关闭）。
		EnableFirstByteRetry *bool `json:"enableFirstByteRetry"`
		// Restricted403RotateMax：命中上游风控限制（11140）后允许换号重试的最大次数。
		// 0（默认）= 命中即停：绝不把同一请求再打给其他账号，避免连坐扩大封禁。
		Restricted403RotateMax *int `json:"restricted403RotateMax"`
		// RestrictedWindowHours：命中 11140 后账号完全暂停的时长（小时）。
		// 缺省/非法值回落代码默认 2 小时（社区经验值）；生产 2026-10-31 起按
		// 主人指令设 72——上游解封以「天」计（官方口径 1-3 个工作日），短窗口
		// 到期后的首发复验只会反复重新记账。窗口内后台任务与调度全部跳过；
		// 官方申诉解封后第一发真实成功仍会提前自动清除受限状态。
		RestrictedWindowHours *int `json:"restrictedWindowHours"`
		// DeviceToken：全局兑底真实设备令牌（QIMEI/TuringShield SDK 产物）。仅当凭据
		// 文件未自带 deviceToken 时生效，且只在国内站点发送；空值（默认）关闭管线。
		// 网关绝不生成/伪造该头——只透运维护运者从官方客户端提取的真实值。
		DeviceToken string `json:"deviceToken"`
		// RotationPaceMinSeconds/MaxSeconds：模型请求换号重试前的随机等待窗口（秒）。
		// 默认 2–5s；被拒后立即换号连发是机器特征，也是连坐封禁的放大器
		// （hub #422 维护者建议 2–5s 起步）。两个都显式 ≤0 表示关闭该等待。
		RotationPaceMinSeconds *int `json:"rotationPaceMinSeconds"`
		RotationPaceMaxSeconds *int `json:"rotationPaceMaxSeconds"`
		// BackgroundTaskGapMinSeconds/MaxSeconds：后台任务（续期保活/价格探测/warmup）
		// 逐账号或逐模型之间的随机间隔（秒）。默认 2–5s，取代旧固定 1s——固定值
		// 本身就是可识别特征。两个都显式 ≤0 表示关闭该等待。
		BackgroundTaskGapMinSeconds *int `json:"backgroundTaskGapMinSeconds"`
		BackgroundTaskGapMaxSeconds *int `json:"backgroundTaskGapMaxSeconds"`
		// ConversationAffinityEnabled：无显式会话键时，从首个 user 消息派生稳定的
		// X-Conversation-ID，让同一会话的连续轮次落在同一上游前缀缓存分区。
		// 缺省（nil）= 开启；显式 false 关闭，回到「每请求新 UUID」的旧行为。
		// 2026-11-04 实测：开启后 4 账号轮换的同前缀 8 连发命中率 12.5% → 87.5%。
		ConversationAffinityEnabled *bool `json:"conversationAffinityEnabled"`
		// AccountAffinityEnabled：把同一会话优先固定到同一账号（30min TTL）。
		// 上游若按**账号**隔离 prompt 缓存，仅稳定会话 ID 不够 —— 姊妹项目
		// qoder2api 实测：单账号会话命中 93.1%，跨账号只有 65.2%。
		// 缺省（nil）= 开启；显式 false 回到严格轮转。
		AccountAffinityEnabled *bool `json:"accountAffinityEnabled"`
		// EmptyResponseRecovery：实验性空正文恢复；默认关闭，命中时同账号关思考重发一次并单独记录费用。
		EmptyResponseRecovery bool `json:"emptyResponseRecovery"`
	} `json:"upstream"`
	// Models 段可选，用于按模型名做黑白名单控制（大小写不敏感）。
	Models struct {
		// Blocklist：被禁用的模型名列表，命中即拒绝。
		Blocklist []string `json:"blocklist"`
		// Allowlist：白名单；非空时只允许列表内的模型，其余一律拒绝。
		Allowlist []string `json:"allowlist,omitempty"`
		// Accounts：all 控制全局调度，其余键限定各模型的凭据文件名。
		Accounts map[string]modelAccountFileConfig `json:"accounts"`
	} `json:"models"`
	// Routing 段可选：v6 价格驱动路由（站点五态/价格闸/保底/预算）。缺失字段回落默认值。
	Routing routingConfig `json:"routing"`
	// Credit 段可选：仅使用快过期积分（默认关闭）。缺失字段回落默认值。
	Credit creditFileConfig `json:"credit"`
	// Notify 段可选：事件告警（冷却/模型冷却/无可用账号）。默认关闭，不影响现有行为。
	Notify notifyConfig `json:"notify"`
	// Log 段可选：日志目录与保留策略。
	Log struct {
		// Dir：日志目录（默认 "logs"，相对工作目录）。
		// 配成绝对路径即可写到持久化挂载上，避免 /tmp 被清空后排障无从下手。
		Dir string `json:"dir"`
		// KeepDays：按日期滚动日志的保留天数，默认 7；<=0 表示不自动清理。
		// 用指针区分「未配置」（默认 7）与「显式设为 0」（禁用清理）。
		KeepDays *int `json:"keepDays"`
	} `json:"log"`
	// Data 段可选：数据目录（凭据/config.json/status 快照/用量流水/缓存/账本）。
	// 未配置时保持启动工作目录（cwd），行为与旧版完全一致；配置为绝对路径后
	// 进程启动即切换到该目录，所有数据文件统一落那里 —— 用于把数据搬到持久化挂载。
	// 注意：日志不跟随此段（仍由 log 段控制）；本段在 main 读 config.json 之前生效。
	Data struct {
		Dir string `json:"dir"`
	} `json:"data"`
	// Warmup 段可选：5 小时窗口主动触发（默认开启，每日 04:00）。
	Warmup warmupConfig `json:"warmup"`
	// Probe 段可选：模型价格主动探测调度。
	Probe struct {
		Schedule probeScheduleConfig `json:"schedule"`
	} `json:"probe"`
	// Checkin 段可选，控制每日签到与 Buddy 旅行自动化。
	// 省略字段用默认值（全部开启），显式 false 关闭。
	Checkin struct {
		CN struct {
			// Enabled：国内站每日自动签到（默认开启）。
			Enabled *bool `json:"enabled"`
			// Travel：国内站签到后自动派 Buddy 旅行（默认开启）。
			Travel *bool `json:"travel"`
			// Growth：国内站成长任务自动化（接取→上报→领奖，默认开启）。
			Growth *bool `json:"growth"`
			// Makeup：断登自动补签（用补登卡补当月零分断点，每轮最多 1 张，默认开启）。
			Makeup *bool `json:"makeup"`
		} `json:"cn"`
		Intl struct {
			// Enabled：国际站每日自动签到（默认开启）。
			Enabled *bool `json:"enabled"`
			// Dedupe：当日已成功活跃则跳过重复执行（默认开启）。
			// 国际站活跃按次扣额度，网关每次重启都会重跑一轮，升级频繁时一天能刷掉
			// 六七轮；上游只回「今日已签」的幂等文案，不会叫停，去重只能本地记账。
			Dedupe *bool `json:"dedupe"`
		} `json:"intl"`
	} `json:"checkin"`
}

// debugFileConfig 对缺少 debug、null、空对象、空字符串、0/1、true/false 和
// 未知字段全部容错；任何非对象或非布尔值都按 false 处理，不让配置语法细节
// 阻断网关启动。显式 false 仍写入示例和首次部署默认配置，便于发现开关。
type debugFileConfig struct {
	Enabled      bool `json:"enabled"`
	FullRequests bool `json:"fullRequests"`
}

func (d *debugFileConfig) UnmarshalJSON(data []byte) error {
	*d = debugFileConfig{}
	raw := bytes.TrimSpace(data)
	if len(raw) == 0 || bytes.Equal(raw, []byte("null")) {
		return nil
	}
	var object map[string]json.RawMessage
	if err := json.Unmarshal(raw, &object); err != nil {
		return nil // 非对象值按全 false 处理，不阻断启动；未知字段同样忽略。
	}
	d.Enabled = tolerantConfigBool(object["enabled"])
	d.FullRequests = tolerantConfigBool(object["fullRequests"])
	return nil
}

func tolerantConfigBool(raw json.RawMessage) bool {
	raw = bytes.TrimSpace(raw)
	if len(raw) == 0 || bytes.Equal(raw, []byte("null")) || bytes.Equal(raw, []byte(`""`)) {
		return false
	}
	var value bool
	if json.Unmarshal(raw, &value) == nil {
		return value
	}
	var text string
	if json.Unmarshal(raw, &text) == nil {
		switch strings.ToLower(strings.TrimSpace(text)) {
		case "true", "1", "yes", "on":
			return true
		default:
			return false
		}
	}
	var number float64
	if json.Unmarshal(raw, &number) == nil {
		return number == 1
	}
	return false
}

type modelAccountFileConfig struct {
	Allowlist []string `json:"allowlist"`
	Blocklist []string `json:"blocklist"`
}

type debugRequestContextKey struct{}

type debugRequestContext struct {
	mu                  sync.RWMutex
	start               time.Time
	traceID             string
	requestID           uint64
	parentRequestID     string
	model               string
	account             string
	stream              bool
	traceHeaderReceived bool
	deadlinePresent     bool
	deadlineRemainingMS int64
}

type debugJSONSink struct {
	mu     sync.Mutex
	writer io.Writer
	closer io.Closer
}

var (
	debugSinkMu sync.RWMutex
	debugSink   *debugJSONSink
	instanceID  = hostInstanceID()
)

// modelFilter 保存生效的模型黑白名单（已归一化为小写、去重）。
type modelFilter struct {
	blocklist map[string]bool
	allowlist map[string]bool
}

var (
	modelFilterMu sync.RWMutex
	currentFilter = modelFilter{}
)

// setModelFilter 用配置重建模型黑白名单。空列表表示该维度不限制。
func setModelFilter(blocklist, allowlist []string) {
	build := func(names []string) map[string]bool {
		if len(names) == 0 {
			return nil
		}
		out := make(map[string]bool, len(names))
		for _, name := range names {
			key := normalizeModelName(name)
			if key != "" {
				out[key] = true
			}
		}
		if len(out) == 0 {
			return nil
		}
		return out
	}
	modelFilterMu.Lock()
	currentFilter = modelFilter{blocklist: build(blocklist), allowlist: build(allowlist)}
	modelFilterMu.Unlock()
}

// modelDisabled 判断某模型是否被配置禁用，并返回中文原因。
// 规则：黑名单命中即禁用；白名单非空且未命中则禁用；两者都未配置则不限制。
func modelDisabled(model string) (bool, string) {
	key := normalizeModelName(model)
	if key == "" {
		return false, ""
	}
	modelFilterMu.RLock()
	filter := currentFilter
	modelFilterMu.RUnlock()

	if filter.blocklist != nil && filter.blocklist[key] {
		return true, fmt.Sprintf("模型 %s 已被网关禁用（命中黑名单），请联系管理员调整 config.json", model)
	}
	if filter.allowlist != nil && !filter.allowlist[key] {
		return true, fmt.Sprintf("模型 %s 已被网关禁用（不在白名单内），请联系管理员调整 config.json", model)
	}
	return false, ""
}

// modelFilterConfigured 报告当前是否配置了任何黑白名单（用于启动横幅展示）。
func modelFilterConfigured() bool {
	modelFilterMu.RLock()
	defer modelFilterMu.RUnlock()
	return currentFilter.blocklist != nil || currentFilter.allowlist != nil
}

// modelFilterSummary 返回生效的黑名单/白名单条目数（用于启动横幅展示）。
func modelFilterSummary() (blocked, allowed int) {
	modelFilterMu.RLock()
	defer modelFilterMu.RUnlock()
	return len(currentFilter.blocklist), len(currentFilter.allowlist)
}

var (
	modelAccountFilterMu sync.RWMutex
	modelAccountFilters  = map[string]modelAccountFileRule{}
)

type modelAccountFileRule struct {
	allow map[string]bool
	block map[string]bool
}

// setModelAccountFilter 校验并原子替换按模型的凭据文件规则，不能用路径或通配符匹配凭据。
func setModelAccountFilter(config map[string]modelAccountFileConfig) error {
	rules, err := buildModelAccountRules(config)
	if err != nil {
		return err
	}
	modelAccountFilterMu.Lock()
	modelAccountFilters = rules
	modelAccountFilterMu.Unlock()
	return nil
}

func buildModelAccountRules(config map[string]modelAccountFileConfig) (map[string]modelAccountFileRule, error) {
	rules := make(map[string]modelAccountFileRule, len(config))
	seen := make(map[string]bool, len(config))
	for model, entry := range config {
		id := normalizeModelName(model)
		if id == "" {
			return nil, fmt.Errorf("模型名不能为空")
		}
		if seen[id] {
			return nil, fmt.Errorf("模型 %s 重复配置", id)
		}
		seen[id] = true
		rule := modelAccountFileRule{allow: map[string]bool{}, block: map[string]bool{}}
		for _, item := range []struct {
			list []string
			into map[string]bool
		}{{entry.Allowlist, rule.allow}, {entry.Blocklist, rule.block}} {
			for _, raw := range item.list {
				name := strings.TrimSpace(raw)
				if name == "" || name != filepath.Base(name) || strings.ContainsAny(name, `/\\*?[]`) || !strings.HasSuffix(strings.ToLower(name), ".json") {
					return nil, fmt.Errorf("模型 %s 的凭据文件名 %q 无效：仅支持以 .json 结尾的精确文件名，不支持路径或通配符", id, raw)
				}
				item.into[name] = true
			}
		}
		if len(rule.allow) == 0 && len(rule.block) == 0 {
			continue
		}
		rules[id] = rule
	}
	return rules, nil
}

// modelAccountAllowed 同时检查全局 all 与模型专属账号规则。
// 重名文件拒绝匹配，避免不同目录下同名凭据被一起误放行。
func modelAccountAllowed(model string, acc *Account, pool []*Account) (bool, string) {
	modelAccountFilterMu.RLock()
	rule, configured := modelAccountFilters[normalizeModelName(model)]
	global, globalConfigured := modelAccountFilters["all"]
	modelAccountFilterMu.RUnlock()
	if acc == nil || !configured && !globalConfigured {
		return true, ""
	}
	name := filepath.Base(acc.Path)
	for _, other := range pool {
		if other != acc && filepath.Base(other.Path) == name {
			return false, "凭据文件名重复"
		}
	}
	for _, item := range []struct {
		rule  modelAccountFileRule
		label string
	}{{global, "全局"}, {rule, "模型"}} {
		if item.rule.block[name] {
			return false, "命中" + item.label + "账号黑名单"
		}
		if len(item.rule.allow) > 0 && !item.rule.allow[name] {
			return false, "不在" + item.label + "账号白名单"
		}
	}
	return true, ""
}

// modelAccountRuleConfigured 判断该模型是否配置了有效的凭据文件规则。
func modelAccountRuleConfigured(model string) bool {
	modelAccountFilterMu.RLock()
	rule, ok := modelAccountFilters[normalizeModelName(model)]
	global, globalOK := modelAccountFilters["all"]
	modelAccountFilterMu.RUnlock()
	return ok && (len(rule.allow) > 0 || len(rule.block) > 0) || globalOK && (len(global.allow) > 0 || len(global.block) > 0)
}

func modelAccountRuleCount() int {
	modelAccountFilterMu.RLock()
	defer modelAccountFilterMu.RUnlock()
	n := len(modelAccountFilters)
	if _, ok := modelAccountFilters["all"]; ok {
		n--
	}
	return n
}

func modelAccountRuleIDs() []string {
	modelAccountFilterMu.RLock()
	ids := make([]string, 0, len(modelAccountFilters))
	for id := range modelAccountFilters {
		if id != "all" {
			ids = append(ids, id)
		}
	}
	modelAccountFilterMu.RUnlock()
	sort.Strings(ids)
	return ids
}

func ensureJSONEOF(dec *json.Decoder) error {
	var extra any
	if err := dec.Decode(&extra); errors.Is(err, io.EOF) {
		return nil
	} else if err != nil {
		return err
	}
	return errors.New("配置文件包含多个 JSON 值")
}

func initDebugLogging() (func(), error) {
	if !cfg.DebugEnabled {
		return func() {}, nil
	}
	// 采用上游按日轮转的 dailyLogWriter：它写入的目录就是 fork 可配置的 logDir，
	// 因此日志目录可配（fork 特性）与按日切分（上游特性）同时保留。
	f, err := newDailyLogWriter("debug", ".jsonl")
	if err != nil {
		return nil, fmt.Errorf("打开调试日志: %w", err)
	}
	sink := &debugJSONSink{writer: f, closer: f}
	debugSinkMu.Lock()
	debugSink = sink
	debugSinkMu.Unlock()
	return func() {
		debugSinkMu.Lock()
		if debugSink == sink {
			debugSink = nil
		}
		debugSinkMu.Unlock()
		_ = sink.closer.Close()
	}, nil
}

func debugLoggingEnabled() bool {
	debugSinkMu.RLock()
	enabled := debugSink != nil
	debugSinkMu.RUnlock()
	return enabled
}

func hostInstanceID() string {
	host, err := os.Hostname()
	if err != nil || strings.TrimSpace(host) == "" {
		return "unknown"
	}
	return host
}

func ensureDebugRequestContext(r *http.Request, traceID string, start time.Time) *debugRequestContext {
	if current := debugContextFromRequest(r); current != nil {
		return current
	}
	if start.IsZero() {
		start = time.Now()
	}
	received := strings.TrimSpace(r.Header.Get("X-Trace-ID")) != ""
	if traceID == "" {
		traceID = strings.TrimSpace(r.Header.Get("X-Trace-ID"))
	}
	if traceID == "" {
		traceID = newTraceID()
	}
	parentID := strings.TrimSpace(r.Header.Get("X-Parent-Request-ID"))
	if parentID == "" {
		parentID = strings.TrimSpace(r.Header.Get("X-Request-ID"))
	}
	deadline, hasDeadline := r.Context().Deadline()
	remaining := int64(0)
	if hasDeadline {
		remaining = time.Until(deadline).Milliseconds()
	}
	state := &debugRequestContext{
		start:               start,
		traceID:             traceID,
		parentRequestID:     parentID,
		traceHeaderReceived: received,
		deadlinePresent:     hasDeadline,
		deadlineRemainingMS: remaining,
	}
	*r = *r.WithContext(context.WithValue(r.Context(), debugRequestContextKey{}, state))
	return state
}

func newTraceID() string {
	return uuid.NewString()
}

func debugContextFromRequest(r *http.Request) *debugRequestContext {
	if r == nil {
		return nil
	}
	state, _ := r.Context().Value(debugRequestContextKey{}).(*debugRequestContext)
	return state
}

func requestIDFor(r *http.Request) uint64 {
	if state := debugContextFromRequest(r); state != nil {
		state.mu.Lock()
		defer state.mu.Unlock()
		if state.requestID == 0 {
			state.requestID = atomic.AddUint64(&reqCounter, 1)
		}
		return state.requestID
	}
	return atomic.AddUint64(&reqCounter, 1)
}

func requestStartFor(r *http.Request) time.Time {
	if state := debugContextFromRequest(r); state != nil {
		state.mu.RLock()
		defer state.mu.RUnlock()
		return state.start
	}
	return time.Now()
}

func debugSetModelAndStream(r *http.Request, model string, stream bool) {
	if state := debugContextFromRequest(r); state != nil {
		state.mu.Lock()
		state.model = model
		state.stream = stream
		state.mu.Unlock()
	}
}

func debugSetAccount(r *http.Request, account string) {
	if state := debugContextFromRequest(r); state != nil {
		state.mu.Lock()
		state.account = filepath.Base(account)
		state.mu.Unlock()
	}
}

func debugTraceID(r *http.Request) string {
	if state := debugContextFromRequest(r); state != nil {
		state.mu.RLock()
		defer state.mu.RUnlock()
		return state.traceID
	}
	return ""
}

func debugEvent(r *http.Request, level, event string, fields map[string]any) {
	debugSinkMu.RLock()
	sink := debugSink
	debugSinkMu.RUnlock()
	if sink == nil || r == nil {
		return
	}

	state := ensureDebugRequestContext(r, "", time.Time{})
	requestIDFor(r)
	state.mu.RLock()
	start := state.start
	traceID := state.traceID
	requestID := state.requestID
	parentRequestID := state.parentRequestID
	model := state.model
	account := state.account
	stream := state.stream
	traceHeaderReceived := state.traceHeaderReceived
	deadlinePresent := state.deadlinePresent
	deadlineRemainingMS := state.deadlineRemainingMS
	state.mu.RUnlock()

	record := map[string]any{
		"timestamp":             time.Now().UTC().Format(time.RFC3339Nano),
		"level":                 level,
		"event":                 event,
		"trace_id":              traceID,
		"request_id":            requestID,
		"parent_request_id":     parentRequestID,
		"service":               "workbuddy-gateway",
		"instance":              instanceID,
		"version":               version,
		"route":                 r.URL.Path,
		"method":                r.Method,
		"model":                 model,
		"acc":                   account,
		"stream":                stream,
		"elapsed_ms":            time.Since(start).Milliseconds(),
		"client_ip":             requestClientIP(r),
		"remote_addr":           r.RemoteAddr,
		"user_agent":            r.UserAgent(),
		"host":                  r.Host,
		"scheme":                requestScheme(r),
		"content_type":          r.Header.Get("Content-Type"),
		"content_length":        r.ContentLength,
		"transfer_encoding":     strings.Join(r.TransferEncoding, ","),
		"x_forwarded_for":       r.Header.Get("X-Forwarded-For"),
		"x_real_ip":             r.Header.Get("X-Real-IP"),
		"trace_header_received": traceHeaderReceived,
		"deadline_present":      deadlinePresent,
		"deadline_remaining_ms": deadlineRemainingMS,
		"protocol":              r.Proto,
		"tls":                   r.TLS != nil,
		"authorization_present": strings.TrimSpace(r.Header.Get("Authorization")) != "",
		"api_key_fingerprint":   apiKeyFingerprint(r.Header.Get("Authorization")),
	}
	for key, value := range fields {
		record[key] = value
	}

	// 只生成日志用副本，不能改写调用方用于业务判断的字段或错误。
	data, err := json.Marshal(redactDebugValue(record))
	if err != nil {
		return
	}
	sink.mu.Lock()
	n, writeErr := sink.writer.Write(append(data, '\n'))
	sink.mu.Unlock()
	if writeErr != nil || n != len(data)+1 {
		log.Printf("[调试日志] traceId=%s 事件=%s 结果=写入失败 错误类型=%T 业务影响=本条诊断记录可能不完整，不中断模型请求",
			traceID, event, writeErr)
	}
}

func debugBodyReadStarted(r *http.Request) time.Time {
	if !debugLoggingEnabled() {
		return time.Time{}
	}
	started := time.Now()
	debugEvent(r, "debug", "request_body_read_started", debugBodyFields(r, nil, 0, 0, false, nil))
	return started
}

func debugElapsedSince(start time.Time) time.Duration {
	if start.IsZero() {
		return 0
	}
	return time.Since(start)
}

func debugBodyReadCompleted(r *http.Request, body []byte, readDuration, decodeDuration time.Duration, jsonValid bool, decodeErr error) {
	if !debugLoggingEnabled() {
		return
	}
	level := "debug"
	fields := debugBodyFields(r, body, readDuration, decodeDuration, jsonValid, nil)
	if decodeErr != nil {
		level = "warn"
		fields["json_error"] = safeDebugError(decodeErr)
	}
	debugEvent(r, level, "request_body_read_completed", fields)
	debugFullIncomingBody(r, body, decodeErr == nil, false)
}

func debugBodyReadFailed(r *http.Request, body []byte, readStarted time.Time, readErr error) {
	if !debugLoggingEnabled() {
		return
	}
	debugEvent(r, "error", "request_body_read_failed", debugBodyFields(r, body, time.Since(readStarted), 0, false, readErr))
	debugFullIncomingBody(r, body, false, true)
}

func debugBodyFields(r *http.Request, body []byte, readDuration, decodeDuration time.Duration, jsonValid bool, readErr error) map[string]any {
	declared := r.ContentLength
	fields := map[string]any{
		"declared_body_bytes": declared,
		"actual_body_bytes":   len(body),
		"body_read_ms":        durationMilliseconds(readDuration),
		"body_sha256_prefix":  bodyHashPrefix(body),
		"json_valid":          jsonValid,
		"json_decode_ms":      durationMilliseconds(decodeDuration),
		"body_limit_bytes":    int64(0),
		"body_limit_exceeded": false,
		"read_error_type":     "",
		"read_error":          "",
	}
	if readErr != nil {
		fields["read_error_type"] = debugErrorType(readErr)
		fields["read_error"] = safeDebugError(readErr)
	}
	return fields
}

func durationMilliseconds(d time.Duration) float64 {
	return float64(d.Microseconds()) / 1000
}

func bodyHashPrefix(body []byte) string {
	if len(body) == 0 {
		return ""
	}
	sum := sha256.Sum256(body)
	return hex.EncodeToString(sum[:])[:12]
}

func debugErrorType(err error) string {
	switch {
	case errors.Is(err, context.Canceled):
		return "context_canceled"
	case errors.Is(err, context.DeadlineExceeded):
		return "context_deadline_exceeded"
	case errors.Is(err, io.ErrUnexpectedEOF):
		return "unexpected_eof"
	case errors.Is(err, io.EOF):
		return "eof"
	default:
		t := reflect.TypeOf(err)
		if t == nil {
			return "unknown"
		}
		return t.String()
	}
}

func safeDebugError(err error) string {
	if err == nil {
		return ""
	}
	message := strings.ReplaceAll(strings.ReplaceAll(redactSensitiveText(err.Error()), "\r", " "), "\n", " ")
	if len(message) > 300 {
		message = message[:300]
	}
	return message
}

func requestClientIP(r *http.Request) string {
	if forwarded := strings.TrimSpace(strings.Split(r.Header.Get("X-Forwarded-For"), ",")[0]); forwarded != "" {
		return forwarded
	}
	if realIP := strings.TrimSpace(r.Header.Get("X-Real-IP")); realIP != "" {
		return realIP
	}
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err == nil {
		return host
	}
	return r.RemoteAddr
}

func requestScheme(r *http.Request) string {
	if r.TLS != nil {
		return "https"
	}
	return "http"
}

func apiKeyFingerprint(authorization string) string {
	parts := strings.Fields(authorization)
	secret := strings.TrimSpace(authorization)
	if len(parts) == 2 && strings.EqualFold(parts[0], "Bearer") {
		secret = parts[1]
	}
	if secret == "" {
		return ""
	}
	sum := sha256.Sum256([]byte(secret))
	return hex.EncodeToString(sum[:])[:12]
}
