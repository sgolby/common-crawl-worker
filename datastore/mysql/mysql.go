// mysql.go — opens and verifies the MySQL connection for tools.
package mysql

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	"gosearchtools/datastore"

	driver "github.com/go-sql-driver/mysql"
)

// Open builds a DSN from cfg, opens a pooled *sql.DB, and verifies it with a
// Ping. The caller owns Close().
func Open(ctx context.Context, cfg datastore.MySQLConfig) (*sql.DB, error) {
	dc := driver.NewConfig()
	dc.Net = "tcp"
	dc.Addr = cfg.Host + ":" + cfg.Port
	dc.User = cfg.User
	dc.Passwd = cfg.Password
	dc.DBName = cfg.Name
	dc.ParseTime = true
	dc.Loc = time.Local
	dc.Params = map[string]string{"charset": "utf8mb4"}

	db, err := sql.Open("mysql", dc.FormatDSN())
	if err != nil {
		return nil, fmt.Errorf("mysql: open: %w", err)
	}

	db.SetMaxOpenConns(10)
	db.SetMaxIdleConns(5)
	db.SetConnMaxLifetime(3 * time.Minute)

	pingCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := db.PingContext(pingCtx); err != nil {
		db.Close()
		return nil, fmt.Errorf("mysql: connect %s:%s/%s: %w", cfg.Host, cfg.Port, cfg.Name, err)
	}
	return db, nil
}
