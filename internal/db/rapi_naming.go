package db

import (
	"database/sql"
	"errors"

	"gateway/internal/models"
)

// GetRAPINaming 只读模型的命名相关列（alias/model/notes/vendor/series/
// version/suffix），供保存路径判断派生名与自动生成接口是否需要刷新
// （见 store.RAPINamingStore）。未找到返回 (nil, nil)。
func (db *DB) GetRAPINaming(id int64) (*models.RAPI, error) {
	db.mu.RLock()
	defer db.mu.RUnlock()

	var r models.RAPI
	err := db.conn.QueryRow(`
		SELECT id, alias, model, notes, vendor, series, version, suffix FROM rapi WHERE id = ?
	`, id).Scan(&r.ID, &r.Alias, &r.Model, &r.Notes, &r.Vendor, &r.Series, &r.Version, &r.Suffix)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &r, nil
}
