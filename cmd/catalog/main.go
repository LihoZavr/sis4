package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"
	"github.com/segmentio/kafka-go"
)

type product struct {
	ID        int64     `json:"id"`
	Title     string    `json:"title"`
	Stock     int64     `json:"stock"`
	UpdatedAt time.Time `json:"updated_at"`
}

type stockCommand struct {
	RequestID string `json:"request_id"`
	ProductID int64  `json:"product_id"`
	Stock     int64  `json:"stock"`
}

type app struct {
	db       *pgxpool.Pool
	cache    *redis.Client
	producer *kafka.Writer
	slots    chan struct{}
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	if err := run(ctx); err != nil {
		log.Fatal(err)
	}
}

func run(ctx context.Context) error {
	mode := getenv("MODE", "api")
	if mode != "api" && mode != "worker" {
		return fmt.Errorf("unknown MODE %q", mode)
	}
	config, err := pgxpool.ParseConfig(getenv("DATABASE_URL", "postgres://catalog:catalog@127.0.0.1:5432/catalog?sslmode=disable"))
	if err != nil {
		return err
	}
	config.MaxConns = 20
	db, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		return err
	}
	defer db.Close()
	cache := redis.NewClient(&redis.Options{Addr: getenv("REDIS_ADDR", "127.0.0.1:6379"), DialTimeout: 100 * time.Millisecond, ReadTimeout: 100 * time.Millisecond, WriteTimeout: 100 * time.Millisecond, PoolSize: 20})
	defer cache.Close()
	broker := getenv("KAFKA_BROKER", "127.0.0.1:9092")
	topic := getenv("KAFKA_TOPIC", "stock-commands")
	if mode == "worker" {
		return work(ctx, db, cache, broker, topic)
	}
	producer := &kafka.Writer{Addr: kafka.TCP(broker), Topic: topic, Balancer: &kafka.Hash{}, RequiredAcks: kafka.RequireAll, MaxAttempts: 2, WriteTimeout: 500 * time.Millisecond, AllowAutoTopicCreation: true}
	defer producer.Close()
	a := &app{db: db, cache: cache, producer: producer, slots: make(chan struct{}, 128)}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})
	mux.HandleFunc("GET /readyz", a.ready)
	mux.HandleFunc("GET /api/v1/products/{id}", a.getProduct)
	mux.HandleFunc("GET /api/v1/products", a.listProducts)
	mux.HandleFunc("POST /api/v1/products/{id}/stock", a.setStock)
	server := &http.Server{Addr: getenv("HTTP_ADDR", ":8080"), Handler: a.limit(mux), ReadHeaderTimeout: 2 * time.Second, ReadTimeout: 3 * time.Second, WriteTimeout: 3 * time.Second, IdleTimeout: 30 * time.Second}
	go func() {
		<-ctx.Done()
		shutdown, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = server.Shutdown(shutdown)
	}()
	log.Printf("catalog API listening on %s", server.Addr)
	err = server.ListenAndServe()
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

func getenv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func (a *app) limit(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case a.slots <- struct{}{}:
			defer func() { <-a.slots }()
		case <-r.Context().Done():
			http.Error(w, "request canceled", http.StatusRequestTimeout)
			return
		default:
			http.Error(w, "busy", http.StatusServiceUnavailable)
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 900*time.Millisecond)
		defer cancel()
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

func (a *app) ready(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 200*time.Millisecond)
	defer cancel()
	if err := a.db.Ping(ctx); err != nil {
		http.Error(w, "database unavailable", http.StatusServiceUnavailable)
		return
	}
	w.WriteHeader(http.StatusOK)
}

func parseID(w http.ResponseWriter, r *http.Request) (int64, bool) {
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil || id <= 0 {
		http.Error(w, "invalid product id", http.StatusBadRequest)
		return 0, false
	}
	return id, true
}

func (a *app) getProduct(w http.ResponseWriter, r *http.Request) {
	id, ok := parseID(w, r)
	if !ok {
		return
	}
	key := fmt.Sprintf("product:%d", id)
	cacheCtx, cancel := context.WithTimeout(r.Context(), 100*time.Millisecond)
	data, err := a.cache.Get(cacheCtx, key).Bytes()
	cancel()
	if err == nil && json.Valid(data) {
		jsonResponse(w, http.StatusOK, data)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 500*time.Millisecond)
	defer cancel()
	var p product
	err = a.db.QueryRow(ctx, "SELECT id, title, stock, updated_at FROM products WHERE id=$1", id).Scan(&p.ID, &p.Title, &p.Stock, &p.UpdatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		http.Error(w, "product not found", http.StatusNotFound)
		return
	}
	if err != nil {
		http.Error(w, "database unavailable", http.StatusServiceUnavailable)
		return
	}
	data, _ = json.Marshal(p)
	cacheCtx, cancel = context.WithTimeout(r.Context(), 100*time.Millisecond)
	_ = a.cache.Set(cacheCtx, key, data, 5*time.Second).Err()
	cancel()
	jsonResponse(w, http.StatusOK, data)
}

func (a *app) listProducts(w http.ResponseWriter, r *http.Request) {
	q := strings.TrimSpace(r.URL.Query().Get("q"))
	if len(q) > 80 {
		http.Error(w, "query too long", http.StatusBadRequest)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 600*time.Millisecond)
	defer cancel()
	var rows pgx.Rows
	var err error
	if q == "" {
		rows, err = a.db.Query(ctx, "SELECT id, title, stock, updated_at FROM products ORDER BY id LIMIT 20")
	} else {
		rows, err = a.db.Query(ctx, "SELECT id, title, stock, updated_at FROM products WHERE title ILIKE $1 ORDER BY id LIMIT 20", "%"+q+"%")
	}
	if err != nil {
		http.Error(w, "database unavailable", http.StatusServiceUnavailable)
		return
	}
	defer rows.Close()
	items := make([]product, 0, 20)
	for rows.Next() {
		var p product
		if err := rows.Scan(&p.ID, &p.Title, &p.Stock, &p.UpdatedAt); err != nil {
			http.Error(w, "database error", http.StatusServiceUnavailable)
			return
		}
		items = append(items, p)
	}
	if rows.Err() != nil {
		http.Error(w, "database error", http.StatusServiceUnavailable)
		return
	}
	data, _ := json.Marshal(map[string]any{"items": items})
	jsonResponse(w, http.StatusOK, data)
}

func (a *app) setStock(w http.ResponseWriter, r *http.Request) {
	id, ok := parseID(w, r)
	if !ok {
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, 4096)
	var input struct {
		RequestID string `json:"request_id"`
		Stock     int64  `json:"stock"`
	}
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(&input); err != nil || len(input.RequestID) < 1 || len(input.RequestID) > 128 || input.Stock < 0 {
		http.Error(w, "invalid command", http.StatusBadRequest)
		return
	}
	var extra any
	if dec.Decode(&extra) != io.EOF {
		http.Error(w, "extra JSON", http.StatusBadRequest)
		return
	}
	cmd := stockCommand{RequestID: input.RequestID, ProductID: id, Stock: input.Stock}
	data, _ := json.Marshal(cmd)
	ctx, cancel := context.WithTimeout(r.Context(), 700*time.Millisecond)
	defer cancel()
	var exists bool
	if err := a.db.QueryRow(ctx, "SELECT EXISTS(SELECT 1 FROM products WHERE id=$1)", id).Scan(&exists); err != nil {
		http.Error(w, "database unavailable", http.StatusServiceUnavailable)
		return
	}
	if !exists {
		http.Error(w, "product not found", http.StatusNotFound)
		return
	}
	if err := a.producer.WriteMessages(ctx, kafka.Message{Key: []byte(strconv.FormatInt(id, 10)), Value: data}); err != nil {
		http.Error(w, "broker unavailable", http.StatusServiceUnavailable)
		return
	}
	jsonResponse(w, http.StatusAccepted, []byte(fmt.Sprintf(`{"status":"accepted","request_id":%q}`, input.RequestID)))
}

func jsonResponse(w http.ResponseWriter, code int, data []byte) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_, _ = w.Write(data)
}
