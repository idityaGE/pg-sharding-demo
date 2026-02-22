package db

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"strconv"
	"time"

	_ "github.com/lib/pq"
)

type User struct {
	ID        int64     `json:"id"`
	Name      string    `json:"name"`
	Email     string    `json:"email"`
	UpdatedAt time.Time `json:"updated_at"`
}

type Shard struct {
	Write *sql.DB
	Read  *sql.DB
}

type Store struct {
	Shards []Shard
}

func NewStoreFromEnv(ctx context.Context) (*Store, error) {
	shardCount, err := envInt("SHARD_COUNT", 2)
	if err != nil {
		return nil, err
	}
	if shardCount <= 0 {
		return nil, errors.New("SHARD_COUNT must be > 0")
	}

	shards := make([]Shard, shardCount)
	for i := 0; i < shardCount; i++ {
		writeDSN := os.Getenv(fmt.Sprintf("SHARD_%d_WRITE_DSN", i))
		readDSN := os.Getenv(fmt.Sprintf("SHARD_%d_READ_DSN", i))
		if writeDSN == "" || readDSN == "" {
			return nil, fmt.Errorf("missing SHARD_%d_WRITE_DSN or SHARD_%d_READ_DSN", i)
		}

		writeDB, err := openDB(ctx, writeDSN)
		if err != nil {
			return nil, fmt.Errorf("connect write db for shard %d: %w", i, err)
		}
		readDB, err := openDB(ctx, readDSN)
		if err != nil {
			return nil, fmt.Errorf("connect read db for shard %d: %w", i, err)
		}
		shards[i] = Shard{Write: writeDB, Read: readDB}
	}

	s := &Store{Shards: shards}
	if err := s.Migrate(ctx); err != nil {
		return nil, err
	}
	return s, nil
}

func (s *Store) Migrate(ctx context.Context) error {
	const schema = `
CREATE TABLE IF NOT EXISTS users (
  id BIGINT PRIMARY KEY,
  name TEXT NOT NULL,
  email TEXT NOT NULL,
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);`

	for i, shard := range s.Shards {
		if _, err := shard.Write.ExecContext(ctx, schema); err != nil {
			return fmt.Errorf("migrate shard %d: %w", i, err)
		}
	}
	return nil
}

func (s *Store) ShardForID(id int64) int {
	return int(id % int64(len(s.Shards)))
}

func (s *Store) UpsertUser(ctx context.Context, user User) (int, error) {
	shardID := s.ShardForID(user.ID)
	const q = `
INSERT INTO users (id, name, email, updated_at)
VALUES ($1, $2, $3, NOW())
ON CONFLICT (id)
DO UPDATE SET name = EXCLUDED.name, email = EXCLUDED.email, updated_at = NOW();`
	_, err := s.Shards[shardID].Write.ExecContext(ctx, q, user.ID, user.Name, user.Email)
	if err != nil {
		return shardID, err
	}
	return shardID, nil
}

func (s *Store) GetUser(ctx context.Context, id int64, preferReplica bool) (User, int, string, error) {
	shardID := s.ShardForID(id)
	const q = `SELECT id, name, email, updated_at FROM users WHERE id = $1`

	query := func(db *sql.DB, source string) (User, string, error) {
		var user User
		err := db.QueryRowContext(ctx, q, id).Scan(&user.ID, &user.Name, &user.Email, &user.UpdatedAt)
		if err != nil {
			return User{}, source, err
		}
		return user, source, nil
	}

	if preferReplica {
		user, source, err := query(s.Shards[shardID].Read, "replica")
		if err == nil {
			return user, shardID, source, nil
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return User{}, shardID, source, err
		}
	}

	user, source, err := query(s.Shards[shardID].Write, "primary")
	if err != nil {
		return User{}, shardID, source, err
	}
	return user, shardID, source, nil
}

func openDB(ctx context.Context, dsn string) (*sql.DB, error) {
	db, err := sql.Open("postgres", dsn)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(10)
	db.SetMaxIdleConns(10)
	db.SetConnMaxLifetime(30 * time.Minute)

	pingCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	if err := db.PingContext(pingCtx); err != nil {
		return nil, err
	}
	return db, nil
}

func envInt(key string, fallback int) (int, error) {
	raw := os.Getenv(key)
	if raw == "" {
		return fallback, nil
	}
	v, err := strconv.Atoi(raw)
	if err != nil {
		return 0, fmt.Errorf("invalid %s: %w", key, err)
	}
	return v, nil
}
