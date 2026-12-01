package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// TestGrowthRequestShapeGuard 覆盖成长任务包络的形状守卫：
// 2xx 响应必须是带 code 字段的 JSON 对象，HTML 200 / 缺 code 字段都要报错，
// 避免被当成 code=0 的业务成功（典型后果：领奖被记成 +0 积分）。
func TestGrowthRequestShapeGuard(t *testing.T) {
	for _, tc := range []struct {
		name     string
		status   int
		body     string
		wantErr  bool
		wantCode int
		wantMsg  string
	}{
		{"success", 200, `{"code":0,"msg":"ok"}`, false, 0, "ok"},
		{"business-code", 200, `{"code":10001,"msg":"task not completed"}`, false, 10001, "task not completed"},
		{"missing-code", 200, `{}`, true, 0, ""},
		{"html-200", 200, `<html><body>gateway error</body></html>`, true, 0, ""},
		{"empty-scalar", 200, `"ok"`, true, 0, ""},
		{"http-500", 500, `{"code":0}`, true, 0, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(tc.status)
				w.Write([]byte(tc.body))
			}))
			defer server.Close()
			oldClient := cfg.HttpClient
			cfg.HttpClient = server.Client()
			defer func() { cfg.HttpClient = oldClient }()

			env, status, err := growthRequest(context.Background(), http.MethodGet, server.URL, nil, nil)
			if (err != nil) != tc.wantErr {
				t.Fatalf("err=%v wantErr=%v body=%q", err, tc.wantErr, tc.body)
			}
			if status != tc.status {
				t.Fatalf("status=%d want=%d", status, tc.status)
			}
			if !tc.wantErr {
				if env.Code != tc.wantCode || env.Msg != tc.wantMsg {
					t.Fatalf("env=%+v want code=%d msg=%q", env, tc.wantCode, tc.wantMsg)
				}
			}
		})
	}
}

// TestGrowthReportRejectsHTML200 守住调用方语义：上报拿到 HTML 200 必须判失败，
// 不能因为零值 code 被当成上报成功。
func TestGrowthReportRejectsHTML200(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.Write([]byte(`<!DOCTYPE html><html><body>blocked</body></html>`))
	}))
	defer server.Close()
	oldClient := cfg.HttpClient
	cfg.HttpClient = server.Client()
	defer func() { cfg.HttpClient = oldClient }()

	prof := &upstreamProfile{Base: server.URL}
	auth := &StoredAuth{Auth: StoredTokens{AccessToken: "synthetic-token"}}
	if reportGrowthEvents(context.Background(), prof, auth, []map[string]any{{"eventCode": "heartbeat"}}) {
		t.Fatal("HTML 200 被当成上报成功")
	}
}

// TestGrowthRequestTruncatesHTMLBody 保证错误消息里带可诊断的响应片段。
func TestGrowthRequestTruncatesHTMLBody(t *testing.T) {
	body := "<html>" + strings.Repeat("x", 400) + "</html>"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte(body))
	}))
	defer server.Close()
	oldClient := cfg.HttpClient
	cfg.HttpClient = server.Client()
	defer func() { cfg.HttpClient = oldClient }()

	_, _, err := growthRequest(context.Background(), http.MethodGet, server.URL, nil, nil)
	if err == nil || !strings.Contains(err.Error(), "<html>") || len(err.Error()) > 300 {
		t.Fatalf("err=%v", err)
	}
}
