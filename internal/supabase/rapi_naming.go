package supabase

import (
	"net/http"
	"strconv"

	"gateway/internal/models"
)

// GetRAPINaming 只读模型的命名相关列（见 store.RAPINamingStore）：
// 一次按 id 的列裁剪查询，不拉平台、Key 与绑定表。未找到返回 (nil, nil)。
func (s *Store) GetRAPINaming(id int64) (*models.RAPI, error) {
	var rows []models.RAPI
	q := "select=id,alias,model,notes,vendor,series,version,suffix&id=eq." +
		strconv.FormatInt(id, 10) + "&limit=1"
	if err := s.call(http.MethodGet, tblRAPI, q, nil, &rows); err != nil {
		return nil, err
	}
	if len(rows) == 0 {
		return nil, nil
	}
	return &rows[0], nil
}
