package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"pg-sharding-demo/internal/db"
)

type server struct {
	store *db.Store
}

type createUserRequest struct {
	ID    int64  `json:"id"`
	Name  string `json:"name"`
	Email string `json:"email"`
}

type createUserResponse struct {
	ShardID int `json:"shard_id"`
	db.User
}

type getUserResponse struct {
	ShardID int    `json:"shard_id"`
	Source  string `json:"source"`
	db.User
}

func main() {
	ctx := context.Background()
	store, err := db.NewStoreFromEnv(ctx)
	if err != nil {
		log.Fatalf("failed to initialize store: %v", err)
	}

	srv := &server{store: store}
	mux := http.NewServeMux()
	mux.HandleFunc("/health", srv.health)
	mux.HandleFunc("/users", srv.users)
	mux.HandleFunc("/users/", srv.userByID)
	mux.HandleFunc("/placement/", srv.placement)

	port := getenv("PORT", "8080")
	log.Printf("api listening on :%s", port)
	if err := http.ListenAndServe(":"+port, loggingMiddleware(mux)); err != nil {
		log.Fatalf("server stopped: %v", err)
	}
}

func (s *server) health(w http.ResponseWriter, r *http.Request) {
	respondJSON(w, http.StatusOK, map[string]any{"ok": true, "shards": len(s.store.Shards)})
}

func (s *server) users(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		methodNotAllowed(w, http.MethodPost)
		return
	}

	var req createUserRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		respondError(w, http.StatusBadRequest, "invalid JSON body")
		return
	}
	if req.ID < 0 || strings.TrimSpace(req.Name) == "" || strings.TrimSpace(req.Email) == "" {
		respondError(w, http.StatusBadRequest, "id, name, and email are required")
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()

	user := db.User{ID: req.ID, Name: req.Name, Email: req.Email}
	shardID, err := s.store.UpsertUser(ctx, user)
	if err != nil {
		respondError(w, http.StatusInternalServerError, err.Error())
		return
	}

	writtenUser, shardID, source, err := s.store.GetUser(ctx, req.ID, false)
	if err != nil {
		respondError(w, http.StatusInternalServerError, err.Error())
		return
	}
	log.Printf("write id=%d shard=%d read_after_write_source=%s", req.ID, shardID, source)

	respondJSON(w, http.StatusCreated, createUserResponse{ShardID: shardID, User: writtenUser})
}

func (s *server) userByID(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		methodNotAllowed(w, http.MethodGet)
		return
	}
	idStr := strings.TrimPrefix(r.URL.Path, "/users/")
	id, err := strconv.ParseInt(idStr, 10, 64)
	if err != nil || id < 0 {
		respondError(w, http.StatusBadRequest, "invalid user id")
		return
	}

	preferReplica := strings.ToLower(r.URL.Query().Get("read")) != "primary"

	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	user, shardID, source, err := s.store.GetUser(ctx, id, preferReplica)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			respondError(w, http.StatusNotFound, "user not found")
			return
		}
		respondError(w, http.StatusInternalServerError, err.Error())
		return
	}

	respondJSON(w, http.StatusOK, getUserResponse{ShardID: shardID, Source: source, User: user})
}

func (s *server) placement(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		methodNotAllowed(w, http.MethodGet)
		return
	}
	idStr := strings.TrimPrefix(r.URL.Path, "/placement/")
	id, err := strconv.ParseInt(idStr, 10, 64)
	if err != nil || id < 0 {
		respondError(w, http.StatusBadRequest, "invalid user id")
		return
	}
	shardID := s.store.ShardForID(id)
	respondJSON(w, http.StatusOK, map[string]any{
		"user_id":  id,
		"shard_id": shardID,
		"rule":     fmt.Sprintf("user_id %% %d", len(s.store.Shards)),
	})
}

func loggingMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		next.ServeHTTP(w, r)
		log.Printf("%s %s (%s)", r.Method, r.URL.String(), time.Since(start).Round(time.Millisecond))
	})
}

func methodNotAllowed(w http.ResponseWriter, allowed string) {
	w.Header().Set("Allow", allowed)
	respondError(w, http.StatusMethodNotAllowed, "method not allowed")
}

func respondJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}

func respondError(w http.ResponseWriter, status int, msg string) {
	respondJSON(w, status, map[string]string{"error": msg})
}

func getenv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
