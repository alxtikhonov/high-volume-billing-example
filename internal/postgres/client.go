package postgres

import (
    "database/sql"
    "time"

    _ "github.com/lib/pq"
)

func NewClient(connStr string) (*sql.DB, error) {
    db, err := sql.Open("postgres", connStr)
    if err != nil {
	return nil, err
    }

    // Connection pool settings
    db.SetMaxOpenConns(50)
    db.SetMaxIdleConns(10)
    db.SetConnMaxLifetime(5 * time.Minute)

    if err := db.Ping(); err != nil {
	return nil, err
    }

    return db, nil
}