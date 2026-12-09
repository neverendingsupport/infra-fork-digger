package models

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"fmt"
	"hash/fnv"
	"log/slog"
	"strings"
	"time"

	"gorm.io/gorm"
)

const pullRequestWorkClass int32 = 0x44505257 // "DPRW"

// AcquirePRWorkFence pins the advisory lock and the caller's writes to one
// PostgreSQL session. Writes using the returned handle cannot silently switch
// sessions after a disconnect. The repository lock remains a separate, short
// transaction on that session.
func (db *Database) AcquirePRWorkFence(ctx context.Context, orgID uint, repo string, number int) (*Database, func(), error) {
	if db.GormDB.Dialector.Name() != "postgres" {
		return db, func() {}, nil
	}
	hash := fnv.New32a()
	fmt.Fprintf(hash, "%d/%s#%d", orgID, strings.ToLower(repo), number)
	key := int32(hash.Sum32())
	pool, err := db.GormDB.DB()
	if err != nil {
		return nil, nil, err
	}
	for wait := 25 * time.Millisecond; ; wait = min(wait*2, time.Second) {
		conn, err := pool.Conn(ctx)
		if err != nil {
			return nil, nil, err
		}
		var held bool
		err = conn.QueryRowContext(ctx, "SELECT pg_try_advisory_lock($1,$2)", pullRequestWorkClass, key).Scan(&held)
		if err != nil {
			discardPRWorkConnection(conn)
			return nil, nil, err
		}
		if held {
			scoped := db.GormDB.Session(&gorm.Session{NewDB: true, Context: context.WithoutCancel(ctx)})
			scoped.Statement.ConnPool = conn
			return &Database{GormDB: scoped}, func() {
				defer conn.Close()
				unlockCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
				defer cancel()
				if _, err := conn.ExecContext(unlockCtx, "SELECT pg_advisory_unlock($1,$2)", pullRequestWorkClass, key); err != nil {
					slog.Warn("Could not release PR work fence", "repo", repo, "pr", number, "error", err)
					discardPRWorkConnection(conn)
				}
			}, nil
		}
		conn.Close()
		select {
		case <-ctx.Done():
			return nil, nil, ctx.Err()
		case <-time.After(wait):
		}
	}
}

func discardPRWorkConnection(conn *sql.Conn) {
	_ = conn.Raw(func(any) error { return driver.ErrBadConn })
	_ = conn.Close()
}
