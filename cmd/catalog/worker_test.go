package main

import (
	"context"
	"errors"
	"os"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
)

func TestApplyStockIdempotency(t *testing.T) {
	url := os.Getenv("SIS4_TEST_DATABASE_URL")
	if url == "" {
		t.Skip("set SIS4_TEST_DATABASE_URL for PostgreSQL integration test")
	}
	ctx := context.Background()
	db, err := pgxpool.New(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(db.Close)
	const id = int64(999999999)
	const key = "sis4-integration-command"
	_, _ = db.Exec(ctx, "DELETE FROM processed_stock_commands WHERE request_id=$1", key)
	_, err = db.Exec(ctx, "INSERT INTO products(id,title,stock) VALUES ($1,'Integration test',10) ON CONFLICT (id) DO UPDATE SET stock=10", id)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = db.Exec(ctx, "DELETE FROM processed_stock_commands WHERE request_id=$1", key)
		_, _ = db.Exec(ctx, "DELETE FROM products WHERE id=$1", id)
	})
	if err := applyStock(ctx, db, stockCommand{RequestID: key, ProductID: id, Stock: 7}); err != nil {
		t.Fatal(err)
	}
	if err := applyStock(ctx, db, stockCommand{RequestID: key, ProductID: id, Stock: 3}); err != nil {
		t.Fatal(err)
	}
	var stock int64
	if err := db.QueryRow(ctx, "SELECT stock FROM products WHERE id=$1", id).Scan(&stock); err != nil {
		t.Fatal(err)
	}
	if stock != 7 {
		t.Fatalf("duplicate changed stock to %d", stock)
	}
	if err := applyStock(ctx, db, stockCommand{RequestID: "missing-product", ProductID: id + 1, Stock: 5}); !errors.Is(err, errUnknownProduct) {
		t.Fatalf("got %v", err)
	}
	var count int
	if err := db.QueryRow(ctx, "SELECT count(*) FROM processed_stock_commands WHERE request_id='missing-product'").Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 0 {
		t.Fatal("missing product command marked processed")
	}
}
