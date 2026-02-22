# Sharding + Primary/Replica Demo Architecture (Go + PostgreSQL)

This document explains how the demo system works end-to-end, including shard routing, write/read behavior, and replication, with UML diagrams and code examples.

## 1) What this system demonstrates

The demo combines two distributed data patterns:

- **Horizontal sharding**: user data is split across multiple shards by `user_id % shard_count`
- **Primary/replica topology per shard**:
  - writes go to shard primary
  - reads go to shard replica by default
  - optional `?read=primary` allows strict read-after-write

Current topology:

- Shard 0: `shard1-primary` + `shard1-replica`
- Shard 1: `shard2-primary` + `shard2-replica`
- API service: `sharding-api`

## 2) High-level architecture (UML Component Diagram)

```mermaid
flowchart LR
    Client[Client / curl / app]
    API[Go API\ncmd/api/main.go]
    Router[Shard Router\ninternal/db/store.go]

    P0[(Shard 0 Primary\nPostgres)]
    R0[(Shard 0 Replica\nPostgres)]
    P1[(Shard 1 Primary\nPostgres)]
    R1[(Shard 1 Replica\nPostgres)]

    Client --> API
    API --> Router

    Router -->|write id%2==0| P0
    Router -->|read id%2==0| R0
    Router -->|write id%2==1| P1
    Router -->|read id%2==1| R1

    P0 -. WAL replication .-> R0
    P1 -. WAL replication .-> R1
```

## 3) Runtime deployment (UML Deployment Diagram)

```mermaid
flowchart TB
    subgraph DockerHost[Docker Host]
      subgraph Net[Compose Network]
        API["Container: sharding-api<br/>port 8080"]

        S1P["Container: shard1-primary<br/>db port 5432 (host 5433)"]
        S1R["Container: shard1-replica<br/>db port 5432 (host 5434)"]

        S2P["Container: shard2-primary<br/>db port 5432 (host 5435)"]
        S2R["Container: shard2-replica<br/>db port 5432 (host 5436)"]
      end
    end

    API --> S1P
    API --> S1R
    API --> S2P
    API --> S2R

    S1P -. replicates .-> S1R
    S2P -. replicates .-> S2R
```

## 4) Request flow (UML Sequence Diagrams)

### 4.1 Write flow: `POST /users`

```mermaid
sequenceDiagram
    participant C as Client
    participant A as API
    participant R as Shard Router
    participant P as Shard Primary

    C->>A: POST /users {id,name,email}
    A->>R: shard = id % shard_count
    A->>P: INSERT ... ON CONFLICT (write)
    P-->>A: OK
    A-->>C: 201 {shard_id,...}
```

### 4.2 Read flow (default replica): `GET /users/{id}`

```mermaid
sequenceDiagram
    participant C as Client
    participant A as API
    participant R as Shard Router
    participant X as Shard Replica
    participant P as Shard Primary

    C->>A: GET /users/{id}
    A->>R: shard = id % shard_count
    A->>X: SELECT ... (replica)
    alt row found on replica
      X-->>A: user row
      A-->>C: 200 {source: "replica"}
    else no row on replica
      X-->>A: no rows
      A->>P: SELECT ... (fallback)
      P-->>A: user row
      A-->>C: 200 {source: "primary"}
    end
```

### 4.3 Read flow (forced primary): `GET /users/{id}?read=primary`

```mermaid
sequenceDiagram
    participant C as Client
    participant A as API
    participant P as Shard Primary

    C->>A: GET /users/{id}?read=primary
    A->>P: SELECT ...
    P-->>A: user row
    A-->>C: 200 {source: "primary"}
```

## 5) Shard routing logic

The shard is derived by deterministic modulo:

```go
func (s *Store) ShardForID(id int64) int {
    return int(id % int64(len(s.Shards)))
}
```

Why this matters:

- same `user_id` always maps to same shard
- very cheap routing computation
- easy to reason about in demos

Tradeoff:

- modulo sharding is simple, but resharding can require data movement if shard count changes

## 6) Read/write split logic

### Write path (`UpsertUser`) goes to primary

```go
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
```

### Read path prefers replica, falls back to primary

```go
func (s *Store) GetUser(ctx context.Context, id int64, preferReplica bool) (User, int, string, error) {
    shardID := s.ShardForID(id)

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
```

## 7) API behavior

- `POST /users`
  - validates input
  - writes to shard primary
  - returns `{shard_id, user}`
- `GET /users/{id}`
  - defaults to replica-first reads
  - response includes `"source": "replica"` or `"source": "primary"`
- `GET /users/{id}?read=primary`
  - bypasses replica
  - enforces primary read
- `GET /placement/{id}`
  - returns deterministic shard mapping for the given id

## 8) Docker + replication wiring

- `docker-compose.yml` defines:
  - 2 Postgres primaries
  - 2 Postgres replicas
  - 1 Go API service
  - healthchecks and health-gated startup ordering

- Primary DB setup:
  - `docker/postgres-primary/init.sql` creates replication role `repl_user`
  - `docker/postgres-primary/pg_hba.conf` allows replication connections

- Replica bootstrap:
  - `docker/postgres-replica/entrypoint.sh` runs `pg_basebackup` from primary
  - writes `primary_conninfo`
  - creates `standby.signal`
  - starts postgres in streaming replication mode

## 9) Example API calls and expected responses

Create users:

```bash
curl -s -X POST http://localhost:8080/users \
  -H 'Content-Type: application/json' \
  -d '{"id":10,"name":"Alice","email":"alice@demo.io"}'
```

Example response:

```json
{
  "shard_id": 0,
  "id": 10,
  "name": "Alice",
  "email": "alice@demo.io",
  "updated_at": "2026-02-21T19:19:33.186462Z"
}
```

Placement check:

```bash
curl -s http://localhost:8080/placement/11
```

```json
{
  "rule": "user_id % 2",
  "shard_id": 1,
  "user_id": 11
}
```

Replica read:

```bash
curl -s http://localhost:8080/users/10
```

```json
{
  "shard_id": 0,
  "source": "replica",
  "id": 10,
  "name": "Alice",
  "email": "alice@demo.io",
  "updated_at": "2026-02-21T19:19:33.186462Z"
}
```

Primary read:

```bash
curl -s 'http://localhost:8080/users/10?read=primary'
```

```json
{
  "shard_id": 0,
  "source": "primary",
  "id": 10,
  "name": "Alice",
  "email": "alice@demo.io",
  "updated_at": "2026-02-21T19:19:33.186462Z"
}
```

## 10) Design tradeoffs and production notes

- Replica reads can lag behind writes; use `read=primary` when consistency is critical.
- Modulo sharding is easy to demo but harder to rebalance than consistent hashing strategies.
- This demo does not include:
  - automatic failover
  - shard rebalancing automation
  - cross-shard joins/transactions
  - observability stack (metrics/traces)

## 11) Code map

- API entrypoint: `cmd/api/main.go`
- Shard + DB logic: `internal/db/store.go`
- Compose topology: `docker-compose.yml`
- Replication bootstrap: `docker/postgres-replica/entrypoint.sh`
- Primary replication config: `docker/postgres-primary/init.sql`, `docker/postgres-primary/pg_hba.conf`
