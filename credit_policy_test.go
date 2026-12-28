package main

// 仅使用快过期积分（credit.onlyExpiring）回归测试。
// 覆盖：默认关闭、配置默认值与热加载、窗口过滤、免费/企业豁免、保可用放行、探测选号。

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func setTestCreditPolicy(t *testing.T, c creditFileConfig) {
	t.Helper()
	prevOn, prevWindow := creditOnlyExpiringEnabled(), creditExpiringWindowDuration()
	setCreditPolicy(c)
	t.Cleanup(func() {
		creditPolicyMu.Lock()
		creditOnlyExpiringOn = prevOn
		creditExpiringWindow = prevWindow
		creditPolicyMu.Unlock()
	})
}

func TestCreditConfigDefaults(t *testing.T) {
	c, err := parseRuntimeConfig([]byte(`{}`))
	if err != nil {
		t.Fatal(err)
	}
	if c.Credit.OnlyExpiring || c.Credit.ExpiringDays != 7 {
		t.Fatalf("defaults should be off with 7 days: %+v", c.Credit)
	}
	if creditOnlyExpiringEnabled() || creditExpiringWindowDuration() != 7*24*time.Hour {
		t.Fatal("runtime credit policy default mismatch")
	}
}

func TestCreditConfigFromFileAndInvalidDays(t *testing.T) {
	isolatePolicies(t)
	dir := t.TempDir()
	fp := filepath.Join(dir, "config.json")
	if err := os.WriteFile(fp, []byte(`{"credit":{"onlyExpiring":true,"expiringDays":3}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := loadRuntimeConfig(fp); err != nil {
		t.Fatal(err)
	}
	if !creditOnlyExpiringEnabled() || creditExpiringWindowDuration() != 3*24*time.Hour {
		t.Fatalf("config not applied: on=%v window=%v", creditOnlyExpiringEnabled(), creditExpiringWindowDuration())
	}
	setTestCreditPolicy(t, creditFileConfig{OnlyExpiring: true, ExpiringDays: -1})
	if creditExpiringWindowDuration() != 7*24*time.Hour {
		t.Fatalf("invalid days should fall back to 7, got %v", creditExpiringWindowDuration())
	}
}

func TestCreditGateFiltersDistantAccounts(t *testing.T) {
	setTestCreditPolicy(t, creditFileConfig{OnlyExpiring: true, ExpiringDays: 7})
	isolateLedgerMirror(t)
	setTestRouting(t, defaultRoutingConfig())
	now := time.Now()
	oldAccounts, oldRR := accounts, rrIndex
	t.Cleanup(func() { accounts, rrIndex = oldAccounts, oldRR })

	near := &Account{
		Path: "near.json", Auth: &StoredAuth{Edition: "cn", Auth: StoredTokens{AccessToken: "synthetic"}},
		QuotaKnown: true, QuotaRemaining: 9999, QuotaExpiresAt: now.Add(3 * 24 * time.Hour).Unix(),
	}
	far := &Account{
		Path: "far.json", Auth: &StoredAuth{Edition: "cn", Auth: StoredTokens{AccessToken: "synthetic"}},
		QuotaKnown: true, QuotaRemaining: 1, QuotaExpiresAt: now.Add(30 * 24 * time.Hour).Unix(),
	}
	accounts, rrIndex = []*Account{far, near}, 0

	got, _, err := nextAccountForModel("paid-model", nil, 0)
	if err != nil || got != near {
		t.Fatalf("expected near-expiry account, got=%v err=%v", got, err)
	}
	if !creditGateBlocksLocked(far, "paid-model", selectionNormal, now) {
		t.Fatal("distant account should be blocked when a near-expiry peer exists")
	}
	if creditGateBlocksLocked(near, "paid-model", selectionNormal, now) {
		t.Fatal("near-expiry account should pass")
	}
}

func TestCreditGateDisabledKeepsOldBehavior(t *testing.T) {
	setTestCreditPolicy(t, creditFileConfig{OnlyExpiring: false, ExpiringDays: 7})
	isolateLedgerMirror(t)
	setTestRouting(t, defaultRoutingConfig())
	now := time.Now()
	oldAccounts, oldRR := accounts, rrIndex
	t.Cleanup(func() { accounts, rrIndex = oldAccounts, oldRR })

	far := &Account{
		Path: "far.json", Auth: &StoredAuth{Edition: "cn", Auth: StoredTokens{AccessToken: "synthetic"}},
		QuotaKnown: true, QuotaRemaining: 100, QuotaExpiresAt: now.Add(30 * 24 * time.Hour).Unix(),
	}
	accounts, rrIndex = []*Account{far}, 0
	got, _, err := nextAccountForModel("paid-model", nil, 0)
	if err != nil || got != far {
		t.Fatalf("disabled policy must keep old behavior: got=%v err=%v", got, err)
	}
}

func TestCreditGateExemptionsAndFallback(t *testing.T) {
	setTestCreditPolicy(t, creditFileConfig{OnlyExpiring: true, ExpiringDays: 7})
	now := time.Now()
	oldAccounts := accounts
	t.Cleanup(func() { accounts = oldAccounts })

	near := &Account{
		Path: "near.json", Edition: "cn", QuotaKnown: true, QuotaRemaining: 100,
		QuotaExpiresAt: now.Add(2 * 24 * time.Hour).Unix(),
	}
	far := &Account{
		Path: "far.json", Edition: "cn", QuotaKnown: true, QuotaRemaining: 100,
		QuotaExpiresAt: now.Add(30 * 24 * time.Hour).Unix(),
	}
	accounts = []*Account{near, far}
	if !creditGateBlocksLocked(far, "paid", selectionNormal, now) {
		t.Fatal("far account must be blocked")
	}
	accounts = []*Account{far}
	if creditGateBlocksLocked(far, "paid", selectionNormal, now) {
		t.Fatal("no near account on site must fall back to allow (availability first)")
	}
	accounts = []*Account{near, far}
	far.QuotaUnlimited = true
	if creditGateBlocksLocked(far, "paid", selectionNormal, now) {
		t.Fatal("enterprise unlimited account must be exempt")
	}
	far.QuotaUnlimited = false
	far.ModelStates = map[string]*modelRuntimeState{"free": {CostClass: modelCostFree}}
	if creditGateBlocksLocked(far, "free", selectionNormal, now) {
		t.Fatal("free model must be exempt")
	}
	if creditGateBlocksLocked(far, "paid", selectionFreeExhausted, now) {
		t.Fatal("zero-credit probe must be exempt")
	}
}

func TestPickProbeAccountHonorsCreditPolicy(t *testing.T) {
	setTestCreditPolicy(t, creditFileConfig{OnlyExpiring: true, ExpiringDays: 7})
	isolateLedgerMirror(t)
	setTestRouting(t, defaultRoutingConfig())
	now := time.Now()
	oldAccounts := accounts
	t.Cleanup(func() { accounts = oldAccounts })

	far := &Account{
		Path: "far.json", Auth: &StoredAuth{Edition: "cn", Auth: StoredTokens{AccessToken: "synthetic"}},
		QuotaKnown: true, QuotaRemaining: 100, QuotaExpiresAt: now.Add(30 * 24 * time.Hour).Unix(),
	}
	near := &Account{
		Path: "near.json", Auth: &StoredAuth{Edition: "cn", Auth: StoredTokens{AccessToken: "synthetic"}},
		QuotaKnown: true, QuotaRemaining: 100, QuotaExpiresAt: now.Add(2 * 24 * time.Hour).Unix(),
	}
	accounts = []*Account{far, near}
	if got := pickProbeAccountForModel("cn", ""); got != near {
		t.Fatalf("paid probe should choose near-expiry account, got=%v", got)
	}
}
