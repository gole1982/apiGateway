package db

import (
	"encoding/json"
	"strings"

	"gateway/internal/models"
)

// settingModelAttrOptions 是模型属性词表（厂商/系列/版本/后缀的已知选项路径）
// 在 settings 表里的键。值是一个 JSON 数组，元素为 models.ModelAttrOption。
const settingModelAttrOptions = "model_attr_options"

// settingModelAttrSeeded 标记词表是否已从存量模型初始化过（一次性）。
const settingModelAttrSeeded = "model_attr_options_seeded"

// GetModelAttrOptions 读取属性词表。未设置或解析失败返回空切片。
func (db *DB) GetModelAttrOptions() ([]models.ModelAttrOption, error) {
	raw, err := db.GetSetting(settingModelAttrOptions)
	if err != nil {
		return nil, err
	}
	if strings.TrimSpace(raw) == "" {
		return nil, nil
	}
	var opts []models.ModelAttrOption
	if err := json.Unmarshal([]byte(raw), &opts); err != nil {
		return nil, nil
	}
	return opts, nil
}

// SetModelAttrOptions 整体写入属性词表。
func (db *DB) SetModelAttrOptions(opts []models.ModelAttrOption) error {
	if opts == nil {
		opts = []models.ModelAttrOption{}
	}
	b, err := json.Marshal(opts)
	if err != nil {
		return err
	}
	return db.SetSetting(settingModelAttrOptions, string(b))
}

// ModelAttrSeeded 报告词表是否已初始化过。
func (db *DB) ModelAttrSeeded() bool {
	v, _ := db.GetSetting(settingModelAttrSeeded)
	return strings.TrimSpace(v) != ""
}

// MarkModelAttrSeeded 标记词表已初始化。
func (db *DB) MarkModelAttrSeeded() error {
	return db.SetSetting(settingModelAttrSeeded, "1")
}
