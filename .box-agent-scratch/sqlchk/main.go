package main

import (
	"database/sql"
	"fmt"

	_ "modernc.org/sqlite"
)

type RAPIStat struct {
	RapiID     int64
	Alias      string
	TotalReqs  int
	SuccessReq int
	Fail401    int
	Fail429    int
	Fail500    int
	FailOther  int
	TotalLat   int
	TokenCount int
	LastUsed   string
}

func main() {
	db, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		panic(err)
	}
	stmts := []string{
		`CREATE TABLE rapi (id INTEGER PRIMARY KEY, alias TEXT)`,
		`CREATE TABLE lapi_rapi_order (lapi_id INTEGER, rapi_id INTEGER, order_index INTEGER)`,
		`CREATE TABLE rapi_metrics (rapi_id INTEGER, lapi_id INTEGER, total_requests INTEGER, success_requests INTEGER, fail_401 INTEGER, fail_429 INTEGER, fail_500 INTEGER, fail_other INTEGER, total_latency_ms INTEGER, token_count INTEGER, last_used DATETIME)`,
		`INSERT INTO rapi (id, alias) VALUES (1,'m1')`,
		`INSERT INTO lapi_rapi_order (lapi_id, rapi_id, order_index) VALUES (5,1,0)`,
	}
	for _, s := range stmts {
		if _, err := db.Exec(s); err != nil {
			panic(err)
		}
	}
	rows, err := db.Query(`
		SELECT m.rapi_id, r.alias,
			COALESCE(m.total_requests,0), COALESCE(m.success_requests,0), COALESCE(m.fail_401,0),
			COALESCE(m.fail_429,0), COALESCE(m.fail_500,0), COALESCE(m.fail_other,0),
			COALESCE(m.total_latency_ms,0), COALESCE(m.token_count,0), m.last_used
		FROM lapi_rapi_order o
		INNER JOIN rapi r ON o.rapi_id = r.id
		LEFT JOIN rapi_metrics m ON m.rapi_id = r.id AND m.lapi_id = ?
		WHERE o.lapi_id = ? ORDER BY o.order_index ASC`, 5, 5)
	if err != nil {
		panic(err)
	}
	defer rows.Close()
	for rows.Next() {
		var s RAPIStat
		err := rows.Scan(&s.RapiID, &s.Alias, &s.TotalReqs, &s.SuccessReq, &s.Fail401, &s.Fail429,
			&s.Fail500, &s.FailOther, &s.TotalLat, &s.TokenCount, &s.LastUsed)
		fmt.Printf("scan err = %v ; row=%+v\n", err, s)
	}
}
