# Go + PostgreSQL Sharding Demo (Primary/Replica)

This demo shows both:

- **Sharding**: users are routed by `user_id % shard_count`
- **Primary/Replica architecture** per shard: writes go to primary, reads prefer replica

## Architecture

- `shard1-primary` + `shard1-replica`
- `shard2-primary` + `shard2-replica`
- `api` (Go service)

Routing rule:

- `shard_id = user_id % 2`

## Run

```bash
cd /home/idityage/quickie/pg-sharding-demo
docker compose up --build
```

API is exposed on `http://localhost:8080`.

## Endpoints

- `GET /health`
- `POST /users`
- `GET /users/{id}` (reads replica by default)
- `GET /users/{id}?read=primary` (force primary read)
- `GET /placement/{id}` (shows shard placement)

## Demo flow

1. Write one user to shard 0 (`id=10`) and one to shard 1 (`id=11`):

```bash
curl -s -X POST http://localhost:8080/users \
  -H 'Content-Type: application/json' \
  -d '{"id":10,"name":"Alice","email":"alice@demo.io"}' | jq

curl -s -X POST http://localhost:8080/users \
  -H 'Content-Type: application/json' \
  -d '{"id":11,"name":"Bob","email":"bob@demo.io"}' | jq
```

2. Check shard routing:

```bash
curl -s http://localhost:8080/placement/10 | jq
curl -s http://localhost:8080/placement/11 | jq
```

3. Read from replica (default):

```bash
curl -s http://localhost:8080/users/10 | jq
curl -s http://localhost:8080/users/11 | jq
```

4. Read from primary:

```bash
curl -s 'http://localhost:8080/users/10?read=primary' | jq
```

## Notes

- Replica reads can lag behind writes briefly.
- For strict read-after-write consistency, use `?read=primary`.
- This setup is for learning and local demos, not production hardening.
