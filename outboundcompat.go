package main

import (
	"bytes"
	"compress/gzip"
	"context"
	"fmt"
	"log"
	"net/http"
	"sort"
	"strings"
	"sync/atomic"

	"github.com/google/uuid"
)

const (
	requestProfileLegacy   = "legacy"
	requestProfileOfficial = "official"
	// 国内站对齐官方 @tencent-ai/codebuddy-code@2.191.3 Linux CLI 实抓请求头。
	observedCNCLIVersion = "2.191.3"
	observedCNCLIUA      = "CLI/2.191.3 CodeBuddy/2.191.3"
	// 国际站桌面端身份按 workbuddy2api-hub wb_identity（2026-10-16 5.8.4 mitmproxy
	// 抓包）与 9router PR #753（从 5.8.4 发行包反读）对齐：UA 第二段是小写
	// workbuddy-ai（国际版 applicationName），版本 5.8.4。
	observedDesktopUAINTL     = "WorkBuddy/5.8.4 workbuddy-ai/5.8.4 CLI/2.161.0"
	observedDesktopVerINTL    = "5.8.4"
	observedDesktopDomainINTL = "www.workbuddy.ai"
)

var officialRequests atomic.Bool

type requestProfileContextKey struct{}

func normalizeRequestProfile(value string) (string, error) {
	switch strings.ToLower(strings.TrimSpace(value)) {
	case "", requestProfileLegacy:
		return requestProfileLegacy, nil
	case requestProfileOfficial:
		return requestProfileOfficial, nil
	default:
		return "", fmt.Errorf("upstream.requestProfile 只支持 legacy 或 official")
	}
}

func setRequestProfile(value string) {
	profile, _ := normalizeRequestProfile(value) // 整份配置已在应用前校验。
	officialRequests.Store(profile == requestProfileOfficial)
}

// 一次逻辑请求只取一次快照，避免热加载使正文、请求头和重试使用不同配置。
func requestProfileFor(r *http.Request) string {
	if r != nil {
		if value, ok := r.Context().Value(requestProfileContextKey{}).(string); ok {
			return value
		}
	}
	profile := requestProfileLegacy
	if officialRequests.Load() {
		profile = requestProfileOfficial
	}
	if r != nil {
		*r = *r.WithContext(context.WithValue(r.Context(), requestProfileContextKey{}, profile))
	}
	return profile
}

// 三个入口在协议转译后共用此处。不要提升 user 角色，不替换客户端指令或工具。
func prepareUpstreamChatRequest(obj map[string]any, r *http.Request, requestID uint64, model string) {
	profile := requestProfileFor(r)
	snapshotEmptyResponseRecovery(r)
	trace := debugTraceID(r)
	applyThinkingRules(obj, model)
	normalizeDeveloperRoles(obj, r, requestID)
	// 首位通配只在客户端原始块上执行一次，不跨协议合并后的文本块边界。
	applyOriginalIdentityReplacements(obj, r, requestID)
	if profile == requestProfileOfficial {
		mergeLeadingInstructionMessages(obj, r, requestID)
	}
	prepareSystemPromptForUpstream(obj, r, requestID, trace)
	applyIdentityRulePass(obj, r, requestID, false)
	ensureUpstreamMaxTokens(obj, r, requestID, trace, model)
	if profile == requestProfileOfficial {
		applyOfficialBodyDefaults(obj, r, requestID, model)
	}
	report := repairToolMessageSequence(obj)
	logToolSequenceRepair(r, trace, requestID, model, report)
	logReasoningHistoryRepair(r, requestID, model, repairReasoningHistory(obj))
}

func applyOfficialBodyDefaults(obj map[string]any, r *http.Request, id uint64, model string) {
	var added []string
	put := func(key string, value any) {
		if old, exists := obj[key]; !exists || old == nil {
			obj[key] = value
			added = append(added, key)
		}
	}
	// Chat 新旧输出预算字段等价；只有没有 max_tokens 时才转换，冲突值不擅自覆盖。
	if value := obj["max_completion_tokens"]; value != nil && obj["max_tokens"] == nil {
		obj["max_tokens"] = value
		delete(obj, "max_completion_tokens")
		added = append(added, "max_completion_tokens->max_tokens")
	}
	// 上游总是 SSE，独立的 usage 事件有助于三个下游协议得到相同计费数据。
	if value, exists := obj["stream_options"]; !exists || value == nil {
		obj["stream_options"] = map[string]any{"include_usage": true}
		added = append(added, "stream_options.include_usage")
	} else if options, ok := value.(map[string]any); ok {
		if old, exists := options["include_usage"]; !exists || old == nil {
			options["include_usage"] = true
			added = append(added, "stream_options.include_usage")
		}
	}
	// 只有该模型有完整桌面样本。其他模型不猜测 temperature 支持范围。
	if normalizeModelName(model) == "deepseek-v4.1-flash" {
		if !clientDeclaredOutputBudget(obj) {
			put("max_tokens", 128000) // 目录尚未就绪时，使用已验证的样本输出上限。
		}
		if obj["top_p"] == nil {
			put("temperature", 1)
		}
	}
	sort.Strings(added)
	log.Printf("[出站兼容] traceId=%s requestId=%d profile=official 阶段=正文准备 模型=%s 补入字段=%v 结果=完成 说明=保留显式档位、用户角色、原文与工具；不复制官方私有提示词",
		debugTraceID(r), id, model, added)
	debugEvent(r, "debug", "official_request_body_prepared", map[string]any{
		"profile": requestProfileOfficial, "defaulted_fields": added,
		"reasoning_effort": obj["reasoning_effort"],
		"business_impact":  "统一三个入口的已验证默认字段；不将high强制升级max，不提升user指令层级",
	})
}

// 仅合并连续前导、无附加元数据的纯文本 system。user、图片、cache_control、
// 中途插入的 system 及其他字段均不猜测或丢弃；强制提示词在合并后才追加。
func mergeLeadingInstructionMessages(obj map[string]any, r *http.Request, id uint64) {
	messages, _ := obj["messages"].([]any)
	var texts []string
	count := 0
	for _, raw := range messages {
		message, ok := raw.(map[string]any)
		if !ok || roleOfMessage(message) != "system" || len(message) != 2 {
			break
		}
		var parts []string
		switch content := message["content"].(type) {
		case string:
			parts = []string{content}
		case []any:
			for _, raw := range content {
				block, ok := raw.(map[string]any)
				if !ok || len(block) != 2 || block["type"] != "text" {
					parts = nil
					break
				}
				text, ok := block["text"].(string)
				if !ok {
					parts = nil
					break
				}
				parts = append(parts, text)
			}
		}
		if parts == nil {
			break
		}
		texts = append(texts, parts...)
		count++
	}
	if count == 0 {
		return
	}
	first := messages[0].(map[string]any)
	_, wasString := first["content"].(string)
	if count == 1 && wasString {
		return
	}
	first["content"] = strings.Join(texts, "\n\n")
	out := make([]any, 0, len(messages)-count+1)
	out = append(out, first)
	out = append(out, messages[count:]...)
	obj["messages"] = out
	log.Printf("[出站兼容] traceId=%s requestId=%d 阶段=指令结构 结果=合并连续前导纯文本system 合并消息数=%d 说明=保留文本顺序，不跨user边界，不记录正文", debugTraceID(r), id, count)
	debugEvent(r, "debug", "official_instruction_messages_merged", map[string]any{
		"messages_merged": count, "business_impact": "仅把已明确标注为system的连续纯文本合并；不提升user角色",
	})
}

func usesObservedDesktopHeaders(profile string, prof *upstreamProfile) bool {
	// 国际站是 11140 风控事故的主场（2026-10-26/28/31 波次全部 intl），
	// 桌面身份必须两站同时生效；profile 仍是总开关（legacy 完全回退旧行为）。
	return profile == requestProfileOfficial
}

// 只用于模型请求。登录/刷新/额度接口由各自站点与接口函数处理。
// 国内站对齐 Linux CLI 2.191.3：TuringShieldSDK 对 linux-x64 豁免，不发送
// X-Device-Token；不伪造无法取得的客户端凭证（真实 token 走配置透传，见
// backendHeaders 的设备令牌管线）。国际站维持桌面身份（也不带设备令牌头，hub #448）。
func applyObservedDesktopHeaders(req *http.Request, prof *upstreamProfile, profile string) {
	if !usesObservedDesktopHeaders(profile, prof) || req.Method != http.MethodPost || req.URL.Path != "/v2/chat/completions" {
		return
	}
	for _, name := range []string{
		"Origin", "Referer", "X-Client-ID", "X-Refresh-Token",
		"X-Device-Token", "X-Device-Token-Error", "acp-connection-id", "X-Parent-Request-ID",
		"X-No-Authorization", "X-No-User-Id", "X-No-Enterprise-Id", "X-No-Department-Info",
		// hub 5.8.4 抓包实锤：官方桌面 chat 不带 X-Machine-ID / X-Session-ID
		//（那两个是反馈上报/计费链路的头）。chat 带上反而是网关特征；
		// 每账号隔离由「不带」保证，不存在共用值关联。
		"X-Machine-ID", "X-Session-ID",
	} {
		req.Header.Del(name)
	}
	// fork：official 门控两站同时生效（intl 是 11140 风控主场，见 usesObservedDesktopHeaders）。
	// 国内站采纳上游 v1.14.49 的官方 CLI 2.191.3 实抓契约（此前伪装无 X-Device-Token 的
	// Windows 桌面端身份会在首次 200 后被上游异步风控吊销会话，issue44）；国际站维持
	// hub 5.8.4 抓包的桌面身份。
	identity := map[string]string{
		"Accept":              "application/json",
		"X-Requested-With":    "XMLHttpRequest",
		"X-Codebuddy-Request": "1",
		"X-Agent-Intent":      "craft",
		"X-Agent-Runtime":     "other",
		"X-Agent-Type":        "main",
		"X-Agent-Core":        "agent-cli",
		"X-Feature-Module":    "cli_local",
		"X-Agent-Purpose":     "conversation",
		"X-Product":           "SaaS",
	}
	if prof.Key == "cn" {
		// 国内站官方 Linux CLI 契约：x-stainless-* 取 CLI 2.191.3 捆绑 SDK 7.39.0 固定值；
		// 实抓无 Accept-Language；X-Domain 由凭据 auth.Domain 提供，不在此覆盖。
		for name, value := range map[string]string{
			"User-Agent":                  observedCNCLIUA,
			"x-stainless-arch":            "x64",
			"x-stainless-lang":            "js",
			"x-stainless-os":              "Linux",
			"x-stainless-package-version": "7.39.0",
			"x-stainless-retry-count":     "0",
			"x-stainless-runtime":         "node",
			"x-stainless-runtime-version": "v24.21.0",
			"X-Client-Version":            observedCNCLIVersion,
			"X-Client-Platform":           "linux",
			"X-Client-Product":            "CodeBuddy",
			"X-IDE-Type":                  "CLI",
			"X-IDE-Name":                  "CLI",
			"X-IDE-Version":               observedCNCLIVersion,
			"X-Private-Data":              "false",
		} {
			identity[name] = value
		}
	} else {
		// 国际站对齐 hub 5.8.4 抓包：UA 第二段 applicationName 是小写 workbuddy-ai，
		// XMLHttp 包装层带 Origin/Referer 与 Accept-Language: en-US；
		// x-stainless-* 取桌面端 SDK 6.25.0 固定值。
		for name, value := range map[string]string{
			"User-Agent":                  observedDesktopUAINTL,
			"x-stainless-arch":            "x64",
			"x-stainless-lang":            "js",
			"x-stainless-os":              "Windows",
			"x-stainless-package-version": "6.25.0",
			"x-stainless-retry-count":     "0",
			"x-stainless-runtime":         "node",
			"x-stainless-runtime-version": "v22.21.1",
			"X-IDE-Type":                  "WorkBuddy",
			"X-IDE-Name":                  "WorkBuddy",
			"X-IDE-Version":               observedDesktopVerINTL,
			"X-Private-Data":              "true",
			"Accept-Language":             "en-US",
			"Origin":                      prof.Origin,
			"Referer":                     prof.Origin + "/",
		} {
			identity[name] = value
		}
	}
	for name, value := range identity {
		req.Header.Set(name, value)
	}
	// 国际站桌面身份显式声明域；凭据已带 auth.Domain（企业自定义域）时不覆盖。
	// 国际版客户端没有设备令牌头（hub #448）：若全局兑底被控制链路带上，这里兜底删除。
	if prof.Key != "cn" {
		if req.Header.Get("X-Domain") == "" {
			req.Header.Set("X-Domain", observedDesktopDomainINTL)
		}
		req.Header.Del("X-Device-Token")
	}
	// 保持同一逻辑请求的 message/request ID 相等；重试沿用，不改变本地审计 TraceID。
	message := strings.ReplaceAll(req.Header.Get(conversationMessageIDHeader), "-", "")
	req.Header.Set(conversationMessageIDHeader, message)
	req.Header.Set("X-Request-ID", message)
	if turn := strings.ReplaceAll(req.Header.Get(conversationRequestIDHeader), "-", ""); turn != "" {
		req.Header.Set(conversationRequestIDHeader, turn)
		req.Header.Set("X-Root-Request-ID", turn)
	}

	if enterprise := req.Header.Get("X-Enterprise-Id"); enterprise != "" {
		req.Header.Set("X-Tenant-Id", enterprise)
	}
	// 同一请求的各次尝试共享链路，每次发送使用独立 span。
	h := prepareConversationContext(req, nil)
	traceID := h.TraceID
	spanID := strings.ReplaceAll(uuid.NewString(), "-", "")[:16]
	req.Header.Set("traceparent", "00-"+traceID+"-"+spanID+"-01")
	req.Header.Set("b3", traceID+"-"+spanID+"-1")
	req.Header.Set("X-B3-TraceId", traceID)
	req.Header.Set("X-B3-SpanId", spanID)
	req.Header.Set("X-B3-Sampled", "1")
	req.Header.Set("X-Trace-ID", traceID)
}

func encodeModelRequest(raw []byte, profile string, prof *upstreamProfile) ([]byte, error) {
	if !usesObservedDesktopHeaders(profile, prof) {
		return raw, nil
	}
	var buf bytes.Buffer
	writer := gzip.NewWriter(&buf)
	if _, err := writer.Write(raw); err != nil {
		return nil, err
	}
	if err := writer.Close(); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}
