package store

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// OpenToRead connects for looking only. It leaves the tables as they are, and
// PostgreSQL refuses every change.
func OpenToRead(ctx context.Context, url string) (*Store, error) {
	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		return nil, err
	}
	cfg.ConnConfig.RuntimeParams["default_transaction_read_only"] = "on"
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, err
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("open the database: %w", err)
	}
	return newStore(pool), nil
}

// Key tells one alert on NASA's stream from every other.
type Key struct {
	Topic     string
	Partition int32
	Offset    int64
	SHA256    [32]byte // of the bytes as they came; a rebuilt topic uses its offsets again
}

// Missing returns those of the keys that are not stored, in the same order.
func (s *Store) Missing(ctx context.Context, source string, keys []Key) ([]Key, error) {
	topics, partitions := make([]string, len(keys)), make([]int32, len(keys))
	offsets, sums := make([]int64, len(keys)), make([][]byte, len(keys))
	for i := range keys {
		k := &keys[i]
		topics[i], partitions[i], offsets[i], sums[i] = k.Topic, k.Partition, k.Offset, k.SHA256[:]
	}
	rows, err := s.pool.Query(ctx, `
		SELECT k.i FROM unnest($2::text[], $3::int[], $4::bigint[], $5::bytea[]) WITH ORDINALITY AS k (topic, partition, kafka_offset, sha256, i)
		WHERE NOT EXISTS (SELECT 1 FROM notices n WHERE n.source = $1 AND n.topic = k.topic AND n.partition = k.partition
			AND n.kafka_offset = k.kafka_offset AND n.sha256 = k.sha256)
		ORDER BY k.i`, source, topics, partitions, offsets, sums)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (Key, error) {
		var i int64
		err := row.Scan(&i)
		if err != nil {
			return Key{}, err
		}
		return keys[i-1], nil
	})
}
