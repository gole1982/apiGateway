package db

import (
	"testing"

	"gateway/internal/models"
)

// GetRAPIAvailability 是保存路径的轻量读（store.RAPIAvailabilityStore 的本地
// 实现）：只要 enabled/available，不组装平台/凭据/绑定。语义必须与
// GetRAPIByID 的两个字段一致，行不存在返回 found=false 而不是错误。
func TestGetRAPIAvailability(t *testing.T) {
	d := setupTestDB(t)

	p := &models.Platform{Name: "avail-plat", BaseURL: "https://avail.test/v1", Token: "sk-avail", Enabled: true}
	if err := d.CreatePlatform(p); err != nil {
		t.Fatalf("CreatePlatform: %v", err)
	}
	r := &models.RAPI{Alias: "avail-model", Model: "avail-model", PlatformID: p.ID, Enabled: true, Available: true}
	if err := d.CreateRAPI(r); err != nil {
		t.Fatalf("CreateRAPI: %v", err)
	}

	en, av, found, err := d.GetRAPIAvailability(r.ID)
	if err != nil || !found || !en || !av {
		t.Fatalf("enabled rapi → (%v,%v,%v,%v), want (true,true,true,nil)", en, av, found, err)
	}

	// 健康态翻转（运行时写，不审计）：轻量读要跟着变。
	if err := d.SetRAPIAvailable(r.ID, false); err != nil {
		t.Fatalf("SetRAPIAvailable: %v", err)
	}
	en, av, found, err = d.GetRAPIAvailability(r.ID)
	if err != nil || !found || !en || av {
		t.Fatalf("unavailable rapi → (%v,%v,%v,%v), want (true,false,true,nil)", en, av, found, err)
	}

	// 停用只改 enabled。
	if err := d.SetRAPIEnabled(r.ID, false); err != nil {
		t.Fatalf("SetRAPIEnabled: %v", err)
	}
	en, av, found, err = d.GetRAPIAvailability(r.ID)
	if err != nil || !found || en || av {
		t.Fatalf("disabled rapi → (%v,%v,%v,%v), want (false,false,true,nil)", en, av, found, err)
	}

	// 不存在 → found=false，且不报错（与中心实现一致）。
	en, av, found, err = d.GetRAPIAvailability(4242)
	if err != nil || found || en || av {
		t.Fatalf("missing rapi → (%v,%v,%v,%v), want (false,false,false,nil)", en, av, found, err)
	}
}
