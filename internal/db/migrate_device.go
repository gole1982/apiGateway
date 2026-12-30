package db

// migrate_device.go —— v4 设备归属隔离的本地迁移。
// 空 origin_device 只表示升级前的历史行，由 NormalizeLegacyDeviceOwnership
// 在设备代码生成后一次性回填；同步插入必须显式写归属。

import (
	"database/sql"
	"fmt"
	"strings"
)

var deviceRootTables = []string{"platform", "credential", "rapi", "lapi"}
var deviceAllTables = []string{"platform", "credential", "rapi", "lapi", "endpoint_credential", "lapi_rapi_order"}

func addDeviceColTx(tx *sql.Tx, table, col, ddl string) error {
	var count int
	if err := tx.QueryRow(`SELECT COUNT(*) FROM pragma_table_info(?) WHERE name=?`, table, col).Scan(&count); err != nil {
		return err
	}
	if count != 0 {
		return nil
	}
	_, err := tx.Exec(ddl)
	return err
}

func lapiHasInlineAliasUniqueTx(tx *sql.Tx) (bool, error) {
	var sqlText string
	if err := tx.QueryRow(`SELECT sql FROM sqlite_master WHERE type='table' AND name='lapi'`).Scan(&sqlText); err != nil {
		return false, err
	}
	normalized := strings.ToLower(strings.Join(strings.Fields(sqlText), " "))
	return strings.Contains(normalized, "alias text not null unique") ||
		strings.Contains(normalized, "alias text unique"), nil
}

// rebuildLAPIForDeviceTx 去掉旧 alias 全局 UNIQUE，保留排序及所有定义列。
// 调用方已关闭外键并在事务中执行，因此 DROP 不会级联清空子表。
func rebuildLAPIForDeviceTx(tx *sql.Tx) error {
	if _, err := tx.Exec(`
		CREATE TABLE lapi_device_new (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			alias TEXT NOT NULL,
			notes TEXT NOT NULL DEFAULT '',
			vendor TEXT NOT NULL DEFAULT '',
			series TEXT NOT NULL DEFAULT '',
			model_name TEXT NOT NULL DEFAULT '',
			version TEXT NOT NULL DEFAULT '',
			suffix TEXT NOT NULL DEFAULT '',
			enabled INTEGER NOT NULL DEFAULT 1,
			sort_order INTEGER NOT NULL DEFAULT 0,
			source TEXT NOT NULL DEFAULT '',
			origin_device TEXT NOT NULL DEFAULT '',
			local_disabled INTEGER NOT NULL DEFAULT 0,
			created_at DATETIME DEFAULT CURRENT_TIMESTAMP
		)
	`); err != nil {
		return err
	}
	keep := []string{"id", "alias", "notes", "vendor", "series", "model_name", "version",
		"suffix", "enabled", "sort_order", "source", "origin_device", "local_disabled", "created_at"}
	copySQL, err := buildCopyCommonColumns(tx, "lapi", "lapi_device_new", keep)
	if err != nil {
		return err
	}
	if _, err := tx.Exec(copySQL); err != nil {
		return err
	}
	_, err = tx.Exec(`DROP TABLE lapi; ALTER TABLE lapi_device_new RENAME TO lapi`)
	return err
}

// migrateDeviceOwnership 原子落地 v4 列与设备隔离唯一索引。
func (db *DB) migrateDeviceOwnership() error {
	db.mu.Lock()
	defer db.mu.Unlock()

	if _, err := db.conn.Exec(`PRAGMA foreign_keys=OFF`); err != nil {
		return fmt.Errorf("device migration disable foreign keys: %w", err)
	}
	defer db.conn.Exec(`PRAGMA foreign_keys=ON`) //nolint:errcheck // best-effort restore

	tx, err := db.conn.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback() //nolint:errcheck // commit 后为 no-op

	for _, table := range deviceAllTables {
		if err := addDeviceColTx(tx, table, "origin_device",
			`ALTER TABLE `+table+` ADD COLUMN origin_device TEXT NOT NULL DEFAULT ''`); err != nil {
			return fmt.Errorf("device migration %s.origin_device: %w", table, err)
		}
	}
	for _, table := range deviceRootTables {
		if err := addDeviceColTx(tx, table, "local_disabled",
			`ALTER TABLE `+table+` ADD COLUMN local_disabled INTEGER NOT NULL DEFAULT 0`); err != nil {
			return fmt.Errorf("device migration %s.local_disabled: %w", table, err)
		}
	}

	rebuild, err := lapiHasInlineAliasUniqueTx(tx)
	if err != nil {
		return fmt.Errorf("inspect lapi uniqueness: %w", err)
	}
	if rebuild {
		if err := rebuildLAPIForDeviceTx(tx); err != nil {
			return fmt.Errorf("rebuild lapi for device ownership: %w", err)
		}
	}

	for _, stmt := range []string{
		`DROP INDEX IF EXISTS idx_platform_base_url`,
		`DROP INDEX IF EXISTS idx_credential_token_hash`,
		`CREATE UNIQUE INDEX IF NOT EXISTS idx_platform_device_base_url ON platform(origin_device, base_url) WHERE base_url <> ''`,
		`CREATE UNIQUE INDEX IF NOT EXISTS idx_credential_device_hash ON credential(origin_device, token_hash) WHERE token_hash <> ''`,
		`CREATE UNIQUE INDEX IF NOT EXISTS idx_lapi_device_alias ON lapi(origin_device, alias)`,
		`CREATE INDEX IF NOT EXISTS idx_rapi_origin ON rapi(origin_device)`,
		`CREATE INDEX IF NOT EXISTS idx_endpoint_credential_origin ON endpoint_credential(origin_device)`,
		`CREATE INDEX IF NOT EXISTS idx_lapi_rapi_order_origin ON lapi_rapi_order(origin_device)`,
	} {
		if _, err := tx.Exec(stmt); err != nil {
			return fmt.Errorf("device migration index: %w", err)
		}
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	return nil
}
