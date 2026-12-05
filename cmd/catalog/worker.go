package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"
	"github.com/segmentio/kafka-go"
)

func work(ctx context.Context, db *pgxpool.Pool, cache *redis.Client, broker, topic string) error {
	reader := kafka.NewReader(kafka.ReaderConfig{Brokers: []string{broker}, Topic: topic, GroupID: "stock-workers", MinBytes: 1, MaxBytes: 1 << 20, MaxWait: 250 * time.Millisecond, CommitInterval: 0})
	defer reader.Close()
	log.Printf("stock worker reading %s from %s", topic, broker)
	for ctx.Err() == nil {
		msg, err := reader.FetchMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			log.Printf("fetch: %v", err)
			pause(ctx)
			continue
		}
		var cmd stockCommand
		if err := json.Unmarshal(msg.Value, &cmd); err != nil || cmd.RequestID == "" || cmd.ProductID <= 0 || cmd.Stock < 0 {
			log.Printf("discarding malformed command at offset %d", msg.Offset)
		} else {
			for ctx.Err() == nil {
				applyCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
				err = applyStock(applyCtx, db, cmd)
				cancel()
				if err == nil || errors.Is(err, errUnknownProduct) {
					break
				}
				log.Printf("apply command %s: %v; retrying", cmd.RequestID, err)
				pause(ctx)
			}
			if ctx.Err() != nil {
				return nil
			}
			if errors.Is(err, errUnknownProduct) {
				log.Printf("discarding command %s: product %d missing", cmd.RequestID, cmd.ProductID)
			}
			invalidateCtx, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
			if e := cache.Del(invalidateCtx, fmt.Sprintf("product:%d", cmd.ProductID)).Err(); e != nil {
				log.Printf("cache invalidation: %v", e)
			}
			cancel()
		}
		for ctx.Err() == nil {
			commitCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
			err = reader.CommitMessages(commitCtx, msg)
			cancel()
			if err == nil {
				break
			}
			log.Printf("commit offset %s: %v", strconv.FormatInt(msg.Offset, 10), err)
			pause(ctx)
		}
	}
	return nil
}

var errUnknownProduct = errors.New("unknown product")

func applyStock(ctx context.Context, db *pgxpool.Pool, cmd stockCommand) error {
	tx, err := db.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	tag, err := tx.Exec(ctx, "INSERT INTO processed_stock_commands(request_id, product_id) VALUES ($1,$2) ON CONFLICT DO NOTHING", cmd.RequestID, cmd.ProductID)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return nil
	}
	tag, err = tx.Exec(ctx, "UPDATE products SET stock=$1, updated_at=now() WHERE id=$2", cmd.Stock, cmd.ProductID)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return errUnknownProduct
	}
	return tx.Commit(ctx)
}

func pause(ctx context.Context) {
	select {
	case <-ctx.Done():
	case <-time.After(500 * time.Millisecond):
	}
}
