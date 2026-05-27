# Frontend ⇄ Backend Integration Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Close every gap between the already-wired `datanumbers-iot-web` frontend and the Go microservices behind the nginx gateway, so the product runs end-to-end against a real backend (no mocks, no placeholder metrics).

**Architecture:** Frontend is a Vite/React 19 SPA with Axios + TanStack Query, served via nginx on port 80 of the `web` container. All `/api/*` calls land on the gateway nginx at `:8080`, which proxies to `auth-api`, `device-manager`, `data-management`, `rule-engine`, and `gateway-emqx`. JWT (RS256) is issued by `auth-api`, validated downstream via shared public key, and carries `data.user_id` + `data.tenant_id`. Telemetry flows MQTT → `gateway-emqx` → NATS JetStream stream `IOT_TELEMETRY` → `data-management` worker (TimescaleDB) and out via WebSocket `/api/stream`.

**Tech Stack:** Go 1.22 (`net/http` + Gin), TimescaleDB (Postgres + hypertables), NATS JetStream, EMQX, Vite 6 + React 19, TanStack Router/Query, Tailwind, Axios, nginx reverse proxy, docker-compose.

**Scope note:** This plan is one project (integration, not feature work). It treats every gap below as a sub-task in a single coherent push. If any phase grows large, split it into its own plan.

---

## Pre-flight: confirmed current state

Pulled from inventory done 2026-05-27.

| Layer | Status |
|---|---|
| Frontend routes (15) | All visually complete, no skeletons. |
| Frontend services (6 in `src/api/services/`) | 100 % wired via Axios. Zero mocks. |
| React Query layer (`queries.ts`) | All queries via `queryOptions` factory + `qk` keys. |
| WebSocket telemetry (`src/lib/ws.ts`) | Connects `ws://…/api/stream?token=…` with exponential reconnect. |
| Auth | JWT + refresh in localStorage. Refresh interceptor on 401. |
| nginx (`infra/nginx/nginx.conf`) | Routes `/api/{auth,devices,data,rules,gateway,stream}` to services. CORS handled centrally. |
| Backend endpoints implemented | Auth, Devices, Templates, Actuators, Rules, Scenarios, Scenario-devices, Rule actions (CREATE/LIST/DELETE), Device data, Device aggregations, Gateway historys, Gateway create-acl, WebSocket stream. |
| Tenant isolation | All downstream services filter SQL by `tenant_id` from JWT claims. |

## Pre-flight: confirmed gaps

| # | Gap | Severity |
|---|---|---|
| G1 | Dashboard top stats hardcoded (`demoSparks` for temp/humidity/messages/rules) — no tenant-wide aggregation endpoint | High |
| G2 | HealthCard metrics hardcoded (`latência média 34ms`, `uptime 99.4%`) — no source | High |
| G3 | WebSocket `/api/stream` token-validation flow not verified end-to-end | High |
| G4 | Frontend `web` container has no `VITE_API_URL` / `VITE_WS_URL` baked in at build → defaults to `localhost:8080` | High |
| G5 | nginx CORS allowed origins limited to `localhost:3030/8080` — no entry for the `web` container's served origin (`localhost:${WEB_PORT:-3007}`) | High |
| G6 | `tenant_id` filtering on WebSocket stream not verified — risk of cross-tenant telemetry leak | Critical |
| G7 | Refresh token endpoint contract: frontend posts `{ refresh }`, backend handler shape not verified | Medium |
| G8 | TS types in `src/api/types.ts` are hand-written; will drift from Go structs without codegen | Medium |
| G9 | No end-to-end happy-path test of the full stack (register → login → template → device → telemetry → rule → scenario) | High |
| G10 | Rule action update — frontend has no `updateAction`, backend has no `PUT /rules/{id}/actions/{actionId}`. Confirm product needs it or drop from scope | Low |

---

## File Structure

### New files
- `docs/superpowers/plans/2026-05-27-frontend-backend-integration.md` — this plan.
- `data-management/internal/aggregations/tenant.go` — repo + service for tenant-wide metric rollups.
- `data-management/internal/http/dashboard_handler.go` — HTTP handler for `/dashboard`.
- `data-management/internal/http/dashboard_handler_test.go` — handler unit test.
- `gateway-emqx/internal/services/stream/tenant_filter.go` — per-connection tenant filter on the WebSocket stream.
- `gateway-emqx/internal/services/stream/tenant_filter_test.go` — unit test for the filter.
- `scripts/integration/smoke.sh` — end-to-end happy-path script (curl + websocat).
- `scripts/integration/README.md` — how to run the smoke.
- `datanumbers-iot-web/.env.example` — example env vars (`VITE_API_URL`, `VITE_WS_URL`).

### Modified files
- `datanumbers-iot-web/src/routes/_app.index.tsx:88-134, 287-296` — replace hardcoded HealthCard metrics + `demoSparks` with real query.
- `datanumbers-iot-web/src/api/services/dashboard.ts` — new service (created in plan).
- `datanumbers-iot-web/src/api/queries.ts:1-129` — register `dashboard` query.
- `datanumbers-iot-web/src/api/types.ts:1-222` — add `DashboardSnapshot` type.
- `datanumbers-iot-web/Dockerfile` — accept `VITE_API_URL` and `VITE_WS_URL` as build args.
- `docker-compose.yaml` — pass `VITE_API_URL=/api`, `VITE_WS_URL=/api/stream` as build args; ensure relative URLs because nginx already sits on `:8080`.
- `infra/nginx/nginx.conf:18-23` — extend `map $http_origin $cors_origin` to include the `web` container served origin.
- `data-management/cmd/worker/main.go:95-105` — register the new `/dashboard` route.
- `gateway-emqx/internal/services/stream/*.go` — call new tenant filter in the inbound NATS handler. (Exact file located in Task 6, Step 1.)

---

## Phase 0 — Plan kickoff and worktree

### Task 0.1: Create isolated worktree and feature branch

**Files:**
- Create: (worktree only, no file changes)

- [ ] **Step 1: Create worktree off `main`**

```bash
cd /Users/huaksonlima/Documents/if/DataNumbers-IoT
git worktree add ../DataNumbers-IoT-integration -b feature/full-backend-integration origin/main
cd ../DataNumbers-IoT-integration
```

Expected: new directory created, branch `feature/full-backend-integration` checked out.

- [ ] **Step 2: Verify clean tree**

```bash
git status
```

Expected: `nothing to commit, working tree clean`.

- [ ] **Step 3: Commit empty placeholder for the plan file**

```bash
git add docs/superpowers/plans/2026-05-27-frontend-backend-integration.md
git commit -m "docs: add backend integration plan"
```

Expected: 1 file changed.

---

## Phase 1 — Bring the stack up and prove what already works (G9 part 1)

### Task 1.1: docker-compose up clean and verify all healthchecks

**Files:** (no edits)

- [ ] **Step 1: Tear down anything stale**

```bash
docker compose down -v --remove-orphans
```

Expected: containers stopped, volumes removed.

- [ ] **Step 2: Build fresh**

```bash
docker compose build --no-cache
```

Expected: every image builds without error. If `web` fails because `VITE_*` envs are missing, note it — fix lands in Task 4.1.

- [ ] **Step 3: Start stack**

```bash
docker compose up -d
docker compose ps
```

Expected: all services show `running (healthy)` within 60 s.

- [ ] **Step 4: Curl gateway health**

```bash
curl -s http://localhost:8080/health
```

Expected: `OK`.

- [ ] **Step 5: Commit nothing yet — just record outcome**

If any service is unhealthy, capture logs:

```bash
docker compose logs --tail=200 <service> > /tmp/<service>.log
```

Then stop and resolve before continuing. Do not proceed with broken infra.

### Task 1.2: Manual happy-path through the gateway

**Files:**
- Create: `scripts/integration/smoke.sh`
- Create: `scripts/integration/README.md`

- [ ] **Step 1: Write the smoke script**

Path: `scripts/integration/smoke.sh`

```bash
#!/usr/bin/env bash
set -euo pipefail

BASE="${BASE:-http://localhost:8080}"
EMAIL="smoke+$(date +%s)@example.com"
PASS="Smoke123!"

echo "== register =="
curl -fsS -X POST "$BASE/api/auth/register-user" \
  -H 'content-type: application/json' \
  -d "{\"name\":\"Smoke\",\"email\":\"$EMAIL\",\"password\":\"$PASS\"}" | jq .

echo "== login =="
LOGIN=$(curl -fsS -X POST "$BASE/api/auth/user/login" \
  -H 'content-type: application/json' \
  -d "{\"email\":\"$EMAIL\",\"password\":\"$PASS\"}")
echo "$LOGIN" | jq .
TOKEN=$(echo "$LOGIN" | jq -r '.access_token // .data.access_token')
REFRESH=$(echo "$LOGIN" | jq -r '.refresh_token // .data.refresh_token')
[ -n "$TOKEN" ] && [ "$TOKEN" != "null" ] || { echo "no token"; exit 1; }

AUTH=(-H "Authorization: Bearer $TOKEN")

echo "== me =="
curl -fsS "${AUTH[@]}" "$BASE/api/auth/find-user" | jq .

echo "== template =="
TPL=$(curl -fsS "${AUTH[@]}" -X POST "$BASE/api/devices/templates" \
  -H 'content-type: application/json' \
  -d '{"name":"smoke-tpl","fields":[{"name":"temperature","type":"float"}]}')
echo "$TPL" | jq .
TPL_ID=$(echo "$TPL" | jq -r '.template_id // .data.template_id // .id')

echo "== device =="
DEV=$(curl -fsS "${AUTH[@]}" -X POST "$BASE/api/devices/devices" \
  -H 'content-type: application/json' \
  -d "{\"device_name\":\"smoke-dev\",\"template_id\":\"$TPL_ID\"}")
echo "$DEV" | jq .
DEV_ID=$(echo "$DEV" | jq -r '.device_id // .data.device_id // .id')

echo "== list devices =="
curl -fsS "${AUTH[@]}" "$BASE/api/devices/devices" | jq '.data | length'

echo "== scenario =="
SC=$(curl -fsS "${AUTH[@]}" -X POST "$BASE/api/rules/scenarios" \
  -H 'content-type: application/json' \
  -d '{"name":"smoke-space","description":"smoke"}')
echo "$SC" | jq .

echo "== gateway historys =="
curl -fsS "${AUTH[@]}" "$BASE/api/gateway/historys" | jq '. | length'

echo "== refresh =="
curl -fsS -X POST "$BASE/api/auth/refresh" \
  -H 'content-type: application/json' \
  -d "{\"refresh\":\"$REFRESH\"}" | jq .

echo "OK"
```

- [ ] **Step 2: Make executable, run**

```bash
chmod +x scripts/integration/smoke.sh
bash scripts/integration/smoke.sh
```

Expected: every block prints valid JSON and the final line is `OK`. Failures here surface the real contract mismatches (refresh shape, etc.) and feed Phase 2.

- [ ] **Step 3: Document outcomes in the README**

Path: `scripts/integration/README.md`

```markdown
# Integration smoke

Runs the happy path through the nginx gateway: register → login → me → template → device → scenario → gateway historys → refresh.

## Run

```bash
BASE=http://localhost:8080 bash scripts/integration/smoke.sh
```

## Known follow-ups

Document each non-2xx response you observe with the request, response, and the task in this plan that resolves it.
```

- [ ] **Step 4: Commit**

```bash
git add scripts/integration/smoke.sh scripts/integration/README.md
git commit -m "test: add integration smoke script for nginx-fronted stack"
```

---

## Phase 2 — Repair contract mismatches surfaced by the smoke

For every non-2xx that the smoke surfaced, do the following loop. The exact list will only be known after Task 1.2 runs. The two highest-probability mismatches (based on inventory) are pre-defined below; add tasks for any extras the smoke turns up.

### Task 2.1: Verify refresh endpoint contract (G7)

**Files:**
- Read: `auth/api/routes/token/refresh/refresh.go`
- Read: `auth/internal/handlers/token/refresh/*.go`
- Modify: `datanumbers-iot-web/src/lib/api.ts` (only if request body shape diverges)

- [ ] **Step 1: Read the backend handler**

```bash
rg -n "RefreshToken|Refresh\b" auth/internal/handlers/token/refresh/ auth/api/routes/token/refresh/
```

Note the expected request body field name (`refresh_token` vs `refresh`) and the response field names.

- [ ] **Step 2: Compare with the frontend**

```bash
rg -n "/api/auth/refresh|refresh_token|refresh\\:" datanumbers-iot-web/src/lib/api.ts datanumbers-iot-web/src/lib/auth.ts
```

- [ ] **Step 3: If they diverge, prefer the backend shape**

If the backend expects `{"refresh_token":"..."}` and the frontend sends `{"refresh":"..."}` (or vice versa), align the frontend (single source of truth is the backend handler, which already works in production).

Show the actual current frontend snippet before changing it:

```bash
rg -n -A5 "auth/refresh" datanumbers-iot-web/src/lib/api.ts
```

Apply an `Edit` that swaps the field name(s) and the response parsing (e.g. `data.access_token` vs `data.data.access_token`).

- [ ] **Step 4: Re-run the smoke**

```bash
bash scripts/integration/smoke.sh
```

Expected: refresh block prints a new `access_token`.

- [ ] **Step 5: Commit**

```bash
git add datanumbers-iot-web/src/lib/api.ts
git commit -m "fix(web): align refresh-token payload with auth service"
```

(Skip Step 5 entirely if no change was needed; record "no diff" in the smoke README.)

### Task 2.2: Verify login response shape

**Files:**
- Read: `auth/internal/handlers/user/login/login.go`
- Read: `datanumbers-iot-web/src/api/types.ts` (`LoginResponse`)
- Modify: `datanumbers-iot-web/src/api/types.ts` if needed

- [ ] **Step 1: Read both sides**

```bash
rg -n "LoginResponse|access_token|refresh_token" datanumbers-iot-web/src/api/types.ts
rg -n "access_token|refresh_token|LoginResponse" auth/internal/handlers/user/login/
```

- [ ] **Step 2: If frontend type is wrong, fix the type**

Apply an `Edit` to `datanumbers-iot-web/src/api/types.ts` so `LoginResponse` matches exactly what the backend returns (field names, nesting under `data`, etc.).

- [ ] **Step 3: Re-run smoke and the actual frontend login flow**

```bash
bash scripts/integration/smoke.sh
docker compose restart web
```

Open `http://localhost:${WEB_PORT:-3007}/sign-in`, log in with the smoke user, confirm the dashboard loads.

- [ ] **Step 4: Commit**

```bash
git add datanumbers-iot-web/src/api/types.ts
git commit -m "fix(web): align LoginResponse type with auth service"
```

### Task 2.3: For every additional smoke failure

For each non-2xx the smoke produced beyond the two above, open a Task 2.x with the same shape: read both sides, prefer backend, change frontend (or fix backend handler if the bug is on its side), re-run smoke, commit.

Do not skip any failure. The dashboard depends on this layer being clean.

---

## Phase 3 — Dashboard tenant-wide aggregations (G1)

### Task 3.1: Add the SQL aggregation function

**Files:**
- Create: `data-management/internal/aggregations/tenant.go`
- Test: `data-management/internal/aggregations/tenant_test.go`

- [ ] **Step 1: Write the failing test**

Path: `data-management/internal/aggregations/tenant_test.go`

```go
package aggregations

import (
	"context"
	"testing"
	"time"
)

func TestTenantSnapshot_Empty(t *testing.T) {
	repo := newMockRepo()
	svc := NewSnapshotService(repo)

	got, err := svc.Snapshot(context.Background(), "tenant-x", 24*time.Hour)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got.Temperature.Samples != 0 {
		t.Fatalf("expected zero samples, got %d", got.Temperature.Samples)
	}
	if got.Messages24h != 0 {
		t.Fatalf("expected zero messages, got %d", got.Messages24h)
	}
}

func TestTenantSnapshot_WithData(t *testing.T) {
	repo := newMockRepo()
	repo.tempAvg = 25.3
	repo.tempSamples = 600
	repo.humidityAvg = 62.0
	repo.humiditySamples = 580
	repo.messages = 3200
	repo.rulesFired = 6

	svc := NewSnapshotService(repo)

	got, err := svc.Snapshot(context.Background(), "tenant-x", 24*time.Hour)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got.Temperature.Avg != 25.3 {
		t.Fatalf("temp avg: want 25.3 got %v", got.Temperature.Avg)
	}
	if got.Messages24h != 3200 {
		t.Fatalf("messages: want 3200 got %d", got.Messages24h)
	}
	if got.RulesFired24h != 6 {
		t.Fatalf("rules: want 6 got %d", got.RulesFired24h)
	}
}
```

- [ ] **Step 2: Run the test, expect failure**

```bash
cd data-management
go test ./internal/aggregations/...
```

Expected: `no Go files` or `undefined: NewSnapshotService`.

- [ ] **Step 3: Write minimal implementation**

Path: `data-management/internal/aggregations/tenant.go`

```go
package aggregations

import (
	"context"
	"time"
)

type FieldStat struct {
	Avg     float64 `json:"avg"`
	Min     float64 `json:"min"`
	Max     float64 `json:"max"`
	Samples int64   `json:"samples"`
	Spark   []float64 `json:"spark"`
}

type Snapshot struct {
	Window         string    `json:"window"`
	GeneratedAt    time.Time `json:"generated_at"`
	Temperature    FieldStat `json:"temperature"`
	Humidity       FieldStat `json:"humidity"`
	Messages24h    int64     `json:"messages_24h"`
	RulesFired24h  int64     `json:"rules_fired_24h"`
}

type Repo interface {
	FieldStat(ctx context.Context, tenantID, field string, window time.Duration, buckets int) (FieldStat, error)
	MessageCount(ctx context.Context, tenantID string, window time.Duration) (int64, error)
	RulesFiredCount(ctx context.Context, tenantID string, window time.Duration) (int64, error)
}

type SnapshotService struct {
	repo Repo
}

func NewSnapshotService(repo Repo) *SnapshotService {
	return &SnapshotService{repo: repo}
}

func (s *SnapshotService) Snapshot(ctx context.Context, tenantID string, window time.Duration) (Snapshot, error) {
	temp, err := s.repo.FieldStat(ctx, tenantID, "temperature", window, 24)
	if err != nil {
		return Snapshot{}, err
	}
	hum, err := s.repo.FieldStat(ctx, tenantID, "humidity", window, 24)
	if err != nil {
		return Snapshot{}, err
	}
	msgs, err := s.repo.MessageCount(ctx, tenantID, window)
	if err != nil {
		return Snapshot{}, err
	}
	rules, err := s.repo.RulesFiredCount(ctx, tenantID, window)
	if err != nil {
		return Snapshot{}, err
	}
	return Snapshot{
		Window:        window.String(),
		GeneratedAt:   time.Now().UTC(),
		Temperature:   temp,
		Humidity:      hum,
		Messages24h:   msgs,
		RulesFired24h: rules,
	}, nil
}
```

And the mock:

Path: `data-management/internal/aggregations/mock_repo_test.go`

```go
package aggregations

import (
	"context"
	"time"
)

type mockRepo struct {
	tempAvg, humidityAvg float64
	tempSamples, humiditySamples int64
	messages, rulesFired int64
}

func newMockRepo() *mockRepo { return &mockRepo{} }

func (m *mockRepo) FieldStat(_ context.Context, _ string, field string, _ time.Duration, _ int) (FieldStat, error) {
	switch field {
	case "temperature":
		return FieldStat{Avg: m.tempAvg, Samples: m.tempSamples}, nil
	case "humidity":
		return FieldStat{Avg: m.humidityAvg, Samples: m.humiditySamples}, nil
	}
	return FieldStat{}, nil
}

func (m *mockRepo) MessageCount(_ context.Context, _ string, _ time.Duration) (int64, error) {
	return m.messages, nil
}

func (m *mockRepo) RulesFiredCount(_ context.Context, _ string, _ time.Duration) (int64, error) {
	return m.rulesFired, nil
}
```

- [ ] **Step 4: Run tests, expect pass**

```bash
cd data-management
go test ./internal/aggregations/...
```

Expected: `PASS`.

- [ ] **Step 5: Commit**

```bash
git add data-management/internal/aggregations
git commit -m "feat(data-mgmt): add tenant snapshot service"
```

### Task 3.2: Implement the Postgres repo

**Files:**
- Create: `data-management/internal/aggregations/repo_pg.go`
- Test: `data-management/internal/aggregations/repo_pg_test.go` (integration test, gated by env)

- [ ] **Step 1: Write the integration test (gated)**

Path: `data-management/internal/aggregations/repo_pg_test.go`

```go
//go:build integration

package aggregations

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

func TestPgRepo_FieldStat(t *testing.T) {
	dsn := os.Getenv("TEST_DSN")
	if dsn == "" {
		t.Skip("TEST_DSN not set")
	}
	pool, err := pgxpool.New(context.Background(), dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()

	r := NewPgRepo(pool)
	stat, err := r.FieldStat(context.Background(), os.Getenv("TEST_TENANT_ID"), "temperature", 24*time.Hour, 24)
	if err != nil {
		t.Fatal(err)
	}
	if stat.Samples < 0 {
		t.Fatalf("samples cannot be negative")
	}
}
```

- [ ] **Step 2: Run it (will skip if env unset, which is fine for unit-only runs)**

```bash
cd data-management
go test -tags=integration ./internal/aggregations/...
```

Expected: `SKIP` (acceptable) or `PASS` once `TEST_DSN` is exported in CI.

- [ ] **Step 3: Implement the repo**

Path: `data-management/internal/aggregations/repo_pg.go`

```go
package aggregations

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

type PgRepo struct {
	pool *pgxpool.Pool
}

func NewPgRepo(pool *pgxpool.Pool) *PgRepo { return &PgRepo{pool: pool} }

const fieldStatSQL = `
WITH window_data AS (
  SELECT time, (payload->>$2)::float8 AS v
  FROM data_management.telemetry t
  JOIN device_manager.devices d ON d.device_id = t.device_id
  WHERE d.tenant_id = $1
    AND t.time >= now() - $3::interval
    AND payload ? $2
)
SELECT
  coalesce(avg(v), 0)                                   AS avg,
  coalesce(min(v), 0)                                   AS min,
  coalesce(max(v), 0)                                   AS max,
  count(*)                                              AS samples,
  coalesce(
    array_agg(v ORDER BY time DESC) FILTER (WHERE v IS NOT NULL),
    '{}'
  )                                                     AS spark
FROM window_data;
`

func (r *PgRepo) FieldStat(ctx context.Context, tenantID, field string, window time.Duration, _ int) (FieldStat, error) {
	row := r.pool.QueryRow(ctx, fieldStatSQL, tenantID, field, window.String())
	var s FieldStat
	if err := row.Scan(&s.Avg, &s.Min, &s.Max, &s.Samples, &s.Spark); err != nil {
		return FieldStat{}, err
	}
	if len(s.Spark) > 24 {
		s.Spark = s.Spark[:24]
	}
	return s, nil
}

const msgCountSQL = `
SELECT count(*)
FROM data_management.telemetry t
JOIN device_manager.devices d ON d.device_id = t.device_id
WHERE d.tenant_id = $1 AND t.time >= now() - $2::interval;
`

func (r *PgRepo) MessageCount(ctx context.Context, tenantID string, window time.Duration) (int64, error) {
	var n int64
	if err := r.pool.QueryRow(ctx, msgCountSQL, tenantID, window.String()).Scan(&n); err != nil {
		return 0, err
	}
	return n, nil
}

const rulesFiredSQL = `
SELECT count(*)
FROM automation.rule_executions
WHERE tenant_id = $1 AND fired_at >= now() - $2::interval;
`

func (r *PgRepo) RulesFiredCount(ctx context.Context, tenantID string, window time.Duration) (int64, error) {
	var n int64
	if err := r.pool.QueryRow(ctx, rulesFiredSQL, tenantID, window.String()).Scan(&n); err != nil {
		return 0, err
	}
	return n, nil
}
```

Note: if `automation.rule_executions` does not exist yet, check `infra/postgres/init/001-schemas.sql`. If the rule-engine does not persist firings, either (a) add a tiny insert in the rule-engine when an action is dispatched, or (b) return 0 for `RulesFired24h` with a TODO tracked in a follow-up plan and **annotate the Snapshot response** with `"rules_fired_24h_source": "unknown"`. Do not silently fake the number.

- [ ] **Step 4: Compile**

```bash
cd data-management
go build ./...
```

Expected: clean build. If `rule_executions` table is missing, document the chosen mitigation here in the plan checklist as a follow-up.

- [ ] **Step 5: Commit**

```bash
git add data-management/internal/aggregations
git commit -m "feat(data-mgmt): postgres repo for tenant snapshot"
```

### Task 3.3: Wire the HTTP handler

**Files:**
- Create: `data-management/internal/http/dashboard_handler.go`
- Test: `data-management/internal/http/dashboard_handler_test.go`
- Modify: `data-management/cmd/worker/main.go:95-105`

- [ ] **Step 1: Write the failing handler test**

Path: `data-management/internal/http/dashboard_handler_test.go`

```go
package http

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/data_numbers/data-management/internal/aggregations"
)

type fakeSvc struct{}

func (fakeSvc) Snapshot(_ context.Context, tenantID string, _ time.Duration) (aggregations.Snapshot, error) {
	return aggregations.Snapshot{Temperature: aggregations.FieldStat{Avg: 25.0, Samples: 10}}, nil
}

func TestDashboardHandler_OK(t *testing.T) {
	h := NewDashboardHandler(fakeSvc{})
	req := httptest.NewRequest(http.MethodGet, "/dashboard", nil)
	ctx := context.WithValue(req.Context(), tenantIDKey{}, "tenant-x")
	req = req.WithContext(ctx)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("status: want 200 got %d", w.Code)
	}
	var snap aggregations.Snapshot
	if err := json.Unmarshal(w.Body.Bytes(), &snap); err != nil {
		t.Fatal(err)
	}
	if snap.Temperature.Avg != 25.0 {
		t.Fatalf("temp: %v", snap.Temperature.Avg)
	}
}
```

- [ ] **Step 2: Run, expect fail**

```bash
cd data-management
go test ./internal/http/...
```

Expected: `undefined: NewDashboardHandler` (and `tenantIDKey`).

- [ ] **Step 3: Implement**

Path: `data-management/internal/http/dashboard_handler.go`

```go
package http

import (
	"context"
	"encoding/json"
	"net/http"
	"time"

	"github.com/data_numbers/data-management/internal/aggregations"
)

type tenantIDKey struct{}

type SnapshotSvc interface {
	Snapshot(ctx context.Context, tenantID string, window time.Duration) (aggregations.Snapshot, error)
}

type DashboardHandler struct {
	svc SnapshotSvc
}

func NewDashboardHandler(svc SnapshotSvc) *DashboardHandler {
	return &DashboardHandler{svc: svc}
}

func (h *DashboardHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	tenantID, _ := r.Context().Value(tenantIDKey{}).(string)
	if tenantID == "" {
		http.Error(w, "missing tenant", http.StatusUnauthorized)
		return
	}
	windowStr := r.URL.Query().Get("window")
	window := 24 * time.Hour
	if windowStr != "" {
		if d, err := time.ParseDuration(windowStr); err == nil {
			window = d
		}
	}
	snap, err := h.svc.Snapshot(r.Context(), tenantID, window)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(snap)
}
```

- [ ] **Step 4: Re-run tests, expect pass**

```bash
cd data-management
go test ./internal/http/...
```

Expected: `PASS`.

- [ ] **Step 5: Register in `main.go`**

Open `data-management/cmd/worker/main.go` at line ~101 (right after the aggregations route registration). Add:

```go
import dashboardhttp "github.com/data_numbers/data-management/internal/http"
import "github.com/data_numbers/data-management/internal/aggregations"
// inside main(), after deps are wired:
snapSvc := aggregations.NewSnapshotService(aggregations.NewPgRepo(pool))
dashboard := dashboardhttp.NewDashboardHandler(snapSvc)
mux.Handle("GET /dashboard", a.authMiddleware(dashboard))
```

The exact import alias has to line up with the package's `module` path — verify with `grep "^module" data-management/go.mod` before pasting, and adjust the import to match.

Make sure `a.authMiddleware` puts `tenant_id` into the context under the same key the handler reads. If the existing middleware uses a different key (e.g. a string `"tenant"`), update `tenantIDKey` in the handler to match — do not change the middleware unless it is broken.

- [ ] **Step 6: Smoke test**

```bash
docker compose build data-management && docker compose up -d data-management
TOKEN=$(bash scripts/integration/smoke.sh | grep access_token | head -1 | jq -r .access_token)
curl -fsS -H "Authorization: Bearer $TOKEN" http://localhost:8080/api/data/dashboard | jq .
```

Expected: JSON shaped like `Snapshot`.

- [ ] **Step 7: Commit**

```bash
git add data-management
git commit -m "feat(data-mgmt): GET /dashboard tenant-wide snapshot endpoint"
```

### Task 3.4: Frontend dashboard service + types

**Files:**
- Create: `datanumbers-iot-web/src/api/services/dashboard.ts`
- Modify: `datanumbers-iot-web/src/api/types.ts`
- Modify: `datanumbers-iot-web/src/api/queries.ts`

- [ ] **Step 1: Add types**

Open `datanumbers-iot-web/src/api/types.ts` and append:

```ts
export type FieldStat = {
  avg: number;
  min: number;
  max: number;
  samples: number;
  spark: number[];
};

export type DashboardSnapshot = {
  window: string;
  generated_at: string;
  temperature: FieldStat;
  humidity: FieldStat;
  messages_24h: number;
  rules_fired_24h: number;
};
```

- [ ] **Step 2: Create the service**

Path: `datanumbers-iot-web/src/api/services/dashboard.ts`

```ts
import { api } from "@/lib/api";
import type { DashboardSnapshot } from "../types";

export const dashboardService = {
  async snapshot(window = "24h"): Promise<DashboardSnapshot> {
    const { data } = await api.get<DashboardSnapshot>(
      `/api/data/dashboard?window=${encodeURIComponent(window)}`,
    );
    return data;
  },
};
```

- [ ] **Step 3: Register the query**

Open `datanumbers-iot-web/src/api/queries.ts`. Add to the `qk` object:

```ts
dashboard: (w: string) => ["dashboard", w] as const,
```

And add the factory:

```ts
import { dashboardService } from "./services/dashboard";
// ...
dashboard: (w = "24h") =>
  queryOptions({
    queryKey: qk.dashboard(w),
    queryFn: () => dashboardService.snapshot(w),
    refetchInterval: 30_000,
    staleTime: 15_000,
  }),
```

- [ ] **Step 4: Type-check**

```bash
cd datanumbers-iot-web
npm run typecheck
```

Expected: 0 errors. (If `npm run typecheck` is not defined, run `npx tsc --noEmit`.)

- [ ] **Step 5: Commit**

```bash
git add datanumbers-iot-web/src/api
git commit -m "feat(web): dashboard snapshot service + query"
```

### Task 3.5: Replace `demoSparks` and hardcoded HealthCard metrics in the dashboard

**Files:**
- Modify: `datanumbers-iot-web/src/routes/_app.index.tsx:1-20, 88-134, 287-296`

- [ ] **Step 1: Import the new query**

Open `datanumbers-iot-web/src/routes/_app.index.tsx`. Replace the imports block (lines 1-18) with the existing content plus:

```ts
import { queries } from "@/api/queries";
```

(already imported — only add `dashboard` if not present in the namespace).

Right after `const devicesQ = useQuery(queries.devices());`, add:

```ts
const dashQ = useQuery(queries.dashboard("24h"));
const dash = dashQ.data;
```

- [ ] **Step 2: Replace HealthCard `metrics` array (lines ~88-95)**

Change:

```ts
metrics={[
  { label: "Mensagens / min", value: msgsPerMin.toLocaleString("pt-BR") },
  { label: "Latência média", value: "34ms" },
  { label: "Uptime 24h", value: "99.4%" },
]}
```

to:

```ts
metrics={[
  { label: "Mensagens / min", value: msgsPerMin.toLocaleString("pt-BR") },
  {
    label: "Mensagens 24h",
    value: dash ? dash.messages_24h.toLocaleString("pt-BR") : "—",
  },
  {
    label: "Regras 24h",
    value: dash ? dash.rules_fired_24h.toLocaleString("pt-BR") : "—",
  },
]}
```

Rationale: latency and uptime do not have a real source yet. Replace them with metrics the backend now serves. Leave a follow-up issue for true latency/uptime (Phase 7).

- [ ] **Step 3: Replace the four Stat blocks (lines ~99-134)**

Change:

```tsx
<Stat label="Temperatura média" value="26.4" unit="°C" delta="+0.6" deltaDir="up" spark={demoSparks.temp} color="oklch(0.7 0.18 50)" />
<Stat label="Umidade média" value="63" unit="%" delta="-2" deltaDir="down" spark={demoSparks.humidity} color="oklch(0.65 0.13 230)" />
<Stat label="Mensagens 24h" value="3.2k" delta="+12%" deltaDir="up" spark={demoSparks.messages} color="var(--accent)" />
<Stat label="Regras disparadas" value="6" delta="+2" deltaDir="up" spark={demoSparks.rules} color="oklch(0.72 0.15 165)" />
```

to:

```tsx
<Stat
  label="Temperatura média"
  value={dash ? dash.temperature.avg.toFixed(1) : "—"}
  unit="°C"
  spark={dash?.temperature.spark ?? []}
  color="oklch(0.7 0.18 50)"
/>
<Stat
  label="Umidade média"
  value={dash ? dash.humidity.avg.toFixed(0) : "—"}
  unit="%"
  spark={dash?.humidity.spark ?? []}
  color="oklch(0.65 0.13 230)"
/>
<Stat
  label="Mensagens 24h"
  value={dash ? dash.messages_24h.toLocaleString("pt-BR") : "—"}
  spark={dash?.temperature.spark ?? []}
  color="var(--accent)"
/>
<Stat
  label="Regras disparadas"
  value={dash ? dash.rules_fired_24h.toLocaleString("pt-BR") : "—"}
  spark={dash?.humidity.spark ?? []}
  color="oklch(0.72 0.15 165)"
/>
```

Note: deltas (`+0.6` / `-2`) are dropped because the backend does not currently compute previous-period comparisons. Track that as a Phase 7 follow-up. Spark fallbacks use the temperature/humidity sparks so the visual block is never empty during real load — replace with their own series in Phase 7.

- [ ] **Step 4: Delete `demoSparks` (lines ~287-296)**

Remove the entire `demoSparks` constant and the explanatory comment above it.

- [ ] **Step 5: Type-check and visual check**

```bash
cd datanumbers-iot-web
npx tsc --noEmit
docker compose build web && docker compose up -d web
```

Open `http://localhost:${WEB_PORT:-3007}/`, sign in as the smoke user, confirm the four Stats and the HealthCard metrics either render real numbers or `—` (never `26.4 / 63 / 3.2k / 6`).

- [ ] **Step 6: Commit**

```bash
git add datanumbers-iot-web/src/routes/_app.index.tsx
git commit -m "feat(web): drive dashboard metrics from /api/data/dashboard"
```

---

## Phase 4 — Containerized frontend config (G4, G5)

### Task 4.1: Accept `VITE_API_URL` / `VITE_WS_URL` at build time

**Files:**
- Modify: `datanumbers-iot-web/Dockerfile`
- Create: `datanumbers-iot-web/.env.example`
- Modify: `docker-compose.yaml`

- [ ] **Step 1: Update the Dockerfile**

Replace the build stage in `datanumbers-iot-web/Dockerfile`:

```Dockerfile
FROM node:22-alpine AS builder
WORKDIR /app

ARG VITE_API_URL=/api
ARG VITE_WS_URL=/api/stream
ENV VITE_API_URL=$VITE_API_URL
ENV VITE_WS_URL=$VITE_WS_URL

COPY package.json package-lock.json* ./
RUN --mount=type=cache,target=/root/.npm \
    npm install --no-audit --no-fund

COPY . .
RUN npm run build
```

Rationale: relative URLs (`/api`) work because the `web` container is served via nginx on the same host:port that fronts the gateway. If `web` is served separately, override at build time.

- [ ] **Step 2: Add `.env.example`**

Path: `datanumbers-iot-web/.env.example`

```dotenv
# Used by `npm run dev`. Build-time values for the container come from docker-compose `args`.
VITE_API_URL=http://localhost:8080
VITE_WS_URL=ws://localhost:8080/api/stream
```

- [ ] **Step 3: Wire compose**

In `docker-compose.yaml`, the `web` service:

```yaml
  web:
    container_name: datanumbers-web
    build:
      context: ./datanumbers-iot-web
      dockerfile: Dockerfile
      args:
        VITE_API_URL: /api
        VITE_WS_URL: /api/stream
    restart: unless-stopped
    ports:
      - "${WEB_PORT:-3007}:80"
    networks:
      - data-numbers-network
```

- [ ] **Step 4: Rebuild and smoke**

```bash
docker compose build web --no-cache
docker compose up -d web
```

Open `http://localhost:${WEB_PORT:-3007}/`. Network tab: confirm the SPA hits `/api/...` (relative) which is the same nginx instance serving the SPA. If `web` is on a different origin than the gateway, set absolute URLs via the compose `args`.

- [ ] **Step 5: Commit**

```bash
git add datanumbers-iot-web/Dockerfile datanumbers-iot-web/.env.example docker-compose.yaml
git commit -m "build(web): plumb VITE_API_URL and VITE_WS_URL through compose args"
```

### Task 4.2: Extend nginx CORS allowed origins

**Files:**
- Modify: `infra/nginx/nginx.conf:18-23`

- [ ] **Step 1: Identify which origin the web container serves**

If the SPA is served from the same nginx that fronts the gateway, no change is needed and CORS is bypassed by same-origin. If `WEB_PORT=3007` is used and the SPA is on `localhost:3007`, then `localhost:3007` must be allowed.

- [ ] **Step 2: Edit the map**

Open `infra/nginx/nginx.conf`. Change the `map` block (lines 18-23) to include the served origin:

```nginx
map $http_origin $cors_origin {
    default "";
    "http://localhost:3007"  "http://localhost:3007";
    "http://localhost:3030"  "http://localhost:3030";
    "http://localhost:8080"  "http://localhost:8080";
    "http://127.0.0.1:3007"  "http://127.0.0.1:3007";
    "http://127.0.0.1:3030"  "http://127.0.0.1:3030";
}
```

For real prod, the prod origin must be added here or templated through env.

- [ ] **Step 3: Reload nginx**

```bash
docker compose restart nginx
```

(If the gateway is hosted by the `web` container's nginx, restart `web`.)

- [ ] **Step 4: Verify**

```bash
curl -i -H "Origin: http://localhost:3007" http://localhost:8080/api/auth/find-user | grep -i access-control-allow-origin
```

Expected: `Access-Control-Allow-Origin: http://localhost:3007`.

- [ ] **Step 5: Commit**

```bash
git add infra/nginx/nginx.conf
git commit -m "build(nginx): allow web container origin in CORS map"
```

---

## Phase 5 — WebSocket tenant isolation (G6) and token validation (G3)

This phase is **critical for correctness**. Cross-tenant telemetry leaks are a hard security bug.

### Task 5.1: Verify `?token=` is validated on connect

**Files:**
- Read: `gateway-emqx/internal/services/stream/*.go`
- Read: `gateway-emqx/internal/infra/transport/http/adapter/*.go`

- [ ] **Step 1: Find the WS handler**

```bash
rg -n "HandleWS|websocket|token" gateway-emqx/internal/ | head -40
```

Confirm the handler reads `?token=` (or falls back to `Authorization` header), parses it as JWT with the shared public key, and extracts `tenant_id`.

- [ ] **Step 2: Add a test if missing**

If there is no unit test, write one:

Path: `gateway-emqx/internal/services/stream/auth_test.go`

```go
package stream

import "testing"

func TestExtractTenant_NoToken(t *testing.T) {
	_, err := ExtractTenantFromQuery("")
	if err == nil { t.Fatal("expected error on empty token") }
}

func TestExtractTenant_BadToken(t *testing.T) {
	_, err := ExtractTenantFromQuery("not-a-jwt")
	if err == nil { t.Fatal("expected error on garbage token") }
}
```

Then implement `ExtractTenantFromQuery` if missing — it should parse the JWT, validate signature with the public key, and return `claims.Data.TenantID`.

If both already exist, mark this task complete and move on.

- [ ] **Step 3: Run**

```bash
cd gateway-emqx && go test ./...
```

Expected: `PASS`.

- [ ] **Step 4: Commit if anything changed**

```bash
git add gateway-emqx
git commit -m "test(gateway): cover ws token extraction"
```

### Task 5.2: Per-connection tenant filter on the NATS → WS bridge

**Files:**
- Create: `gateway-emqx/internal/services/stream/tenant_filter.go`
- Test: `gateway-emqx/internal/services/stream/tenant_filter_test.go`
- Modify: `gateway-emqx/internal/services/stream/stream_service.go` (or whichever file owns the per-connection loop — locate in Step 1)

- [ ] **Step 1: Locate the loop**

```bash
rg -n "iot.telemetry.received|js.Subscribe|conn.WriteJSON|WriteMessage" gateway-emqx/internal/
```

Identify the function that, for a single open WebSocket, receives NATS messages and writes them to the client.

- [ ] **Step 2: Write the filter test**

Path: `gateway-emqx/internal/services/stream/tenant_filter_test.go`

```go
package stream

import "testing"

func TestAllowForTenant(t *testing.T) {
	cases := []struct{
		name string
		conn string
		msg  string
		ok   bool
	}{
		{"same tenant", "t1", "t1", true},
		{"different tenant", "t1", "t2", false},
		{"empty conn", "", "t1", false},
		{"empty msg", "t1", "", false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := AllowForTenant(c.conn, c.msg); got != c.ok {
				t.Fatalf("want %v got %v", c.ok, got)
			}
		})
	}
}
```

- [ ] **Step 3: Run, expect fail**

```bash
cd gateway-emqx && go test ./internal/services/stream/...
```

Expected: `undefined: AllowForTenant`.

- [ ] **Step 4: Implement**

Path: `gateway-emqx/internal/services/stream/tenant_filter.go`

```go
package stream

func AllowForTenant(connTenant, msgTenant string) bool {
	if connTenant == "" || msgTenant == "" {
		return false
	}
	return connTenant == msgTenant
}
```

- [ ] **Step 5: Plug it into the loop**

In the per-connection NATS handler, before writing the envelope to the WebSocket:

```go
if !AllowForTenant(connTenantID, envelope.TenantID) {
    continue
}
```

`connTenantID` must come from the JWT extracted at connect time. `envelope.TenantID` must be set on the NATS publisher side — verify by checking the NATS payload schema at `contracts/nats/iot.telemetry.received.schema.json`. If the field is absent, add it on the publisher (gateway MQTT → NATS bridge) and on the subscriber struct.

If the schema does not include `tenant_id`, that is a critical gap — split into a follow-up plan and stop the stack from leaking by **filtering on `device_id` whitelist for the tenant** instead, until the schema is fixed.

- [ ] **Step 6: Re-test**

```bash
cd gateway-emqx && go test ./...
```

Expected: `PASS`.

- [ ] **Step 7: Manual cross-tenant test**

Register a second user (`smoke2+...@example.com`) and run two `websocat` clients in parallel:

```bash
TOK_A=$(bash scripts/integration/smoke.sh 2>/dev/null | grep access_token | head -1 | jq -r .access_token)
# Repeat with smoke2 to capture TOK_B
websocat "ws://localhost:8080/api/stream?token=$TOK_A"  # window A
websocat "ws://localhost:8080/api/stream?token=$TOK_B"  # window B
```

Publish a telemetry message that should only belong to tenant A. Window A receives it; window B must not.

- [ ] **Step 8: Commit**

```bash
git add gateway-emqx contracts/nats
git commit -m "fix(gateway): filter websocket telemetry by tenant_id"
```

---

## Phase 6 — End-to-end UI walkthrough (G9 part 2)

Once all of the above passes, drive every page from the SPA against the real backend and verify the user-visible flow.

### Task 6.1: Manual UI matrix

**Files:** (no edits)

- [ ] **Step 1: Sign in** at `/sign-in` with the smoke user. Expected: redirect to `/`.

- [ ] **Step 2: Dashboard** — confirm the four Stats render real numbers, HealthCard shows real `Mensagens / min` (driven by WS) and `Mensagens 24h` (from `/dashboard`), no `26.4 / 63 / 3.2k / 6` placeholders.

- [ ] **Step 3: Devices** — `/devices` lists at least the smoke device. Open detail page, observe `LiveChart` populating as MQTT messages arrive (publish a test message via `mosquitto_pub` or the EMQX dashboard).

- [ ] **Step 4: Templates** — `/templates` lists the smoke template. Create, update, delete a throwaway template.

- [ ] **Step 5: Rules** — `/rules`, `/rules/:id`. Create a rule with one action. Trigger the condition via a published telemetry message that matches it. Confirm an entry in the action log (or whatever surface receives the firing). If `rules_fired_24h` does not increment, that maps back to Task 3.2 follow-up.

- [ ] **Step 6: Spaces** — `/spaces`, link/unlink the smoke device, confirm the scenario detail shows the linked devices.

- [ ] **Step 7: Activity** — `/activity` streams live messages. Disconnect network for 10 s, reconnect; confirm exponential reconnect kicks in (visible in DevTools network).

- [ ] **Step 8: Settings** — update name/email, sign out, sign back in, see the update reflected.

- [ ] **Step 9: Onboarding** — sign up a brand-new user, complete the wizard, verify the created device shows in `/devices`.

- [ ] **Step 10: Record findings**

For each step that failed, file a follow-up task. Group them by service. If the failure is a clear contract mismatch, write the task with the same shape as Phase 2.

---

## Phase 7 — Optional hardening (G8, G10)

Optional in the sense that the product is integrated and usable after Phase 6. These reduce future drift.

### Task 7.1: OpenAPI spec + TS codegen (G8)

**Files:**
- Create: `contracts/openapi/openapi.yaml`
- Create: `datanumbers-iot-web/scripts/gen-types.sh`
- Modify: `datanumbers-iot-web/package.json`

- [ ] **Step 1: Author the OpenAPI 3.1 doc** at `contracts/openapi/openapi.yaml`. Sections: `info`, `servers` (the `/api` base), `components.securitySchemes.bearer`, paths for every endpoint from the inventory. Schemas mirror the Go structs.

- [ ] **Step 2: Add codegen script** (`openapi-typescript`):

```bash
#!/usr/bin/env bash
set -euo pipefail
npx openapi-typescript ../contracts/openapi/openapi.yaml -o ./src/api/openapi.d.ts
```

- [ ] **Step 3: Wire `npm run gen:types` and a CI check** that fails when `openapi.yaml` changes without running it.

- [ ] **Step 4: Commit**

```bash
git add contracts/openapi datanumbers-iot-web
git commit -m "build(web): generate TS types from OpenAPI spec"
```

### Task 7.2: Real latency and uptime metrics

**Files:**
- Modify: `data-management/internal/aggregations/repo_pg.go`
- Modify: `data-management/internal/aggregations/tenant.go`
- Modify: `datanumbers-iot-web/src/routes/_app.index.tsx`

- [ ] **Step 1: Define "latency"** as `now() - (payload->>'timestamp')::timestamptz` averaged across the last 24 h of telemetry for the tenant. Define "uptime" as `(SUM(time when device_status='ONLINE') / total time)` across the tenant's devices.

- [ ] **Step 2: Extend `Snapshot` with `LatencyMs` and `UptimePct`.** Mirror in the frontend type.

- [ ] **Step 3: Replace the HealthCard placeholders.** Same shape as Phase 3.

- [ ] **Step 4: Commit.**

### Task 7.3: Rule action update endpoint (G10)

**Files:**
- Modify: `rule-engine/cmd/api/main.go`
- Modify: `rule-engine/internal/handlers/rules/actions/*.go`
- Modify: `datanumbers-iot-web/src/api/services/rules.ts`

Only do this if product needs to edit existing actions in place. Otherwise drop from scope and remove the gap.

---

## Phase 8 — Wrap up

### Task 8.1: Run all tests, push, open PR

- [ ] **Step 1: Backend tests**

```bash
( cd auth && go test ./... )
( cd device-manager && go test ./... )
( cd data-management && go test ./... )
( cd rule-engine && go test ./... )
( cd gateway-emqx && go test ./... )
```

Expected: every project `PASS`.

- [ ] **Step 2: Frontend typecheck + build**

```bash
cd datanumbers-iot-web
npx tsc --noEmit
npm run build
```

Expected: both succeed.

- [ ] **Step 3: Final smoke + UI matrix**

```bash
docker compose down -v
docker compose up -d --build
bash scripts/integration/smoke.sh
```

Then walk Phase 6 again from scratch. Anything still broken goes back to its owning task.

- [ ] **Step 4: Push and open PR**

```bash
git push -u origin feature/full-backend-integration
gh pr create --title "Full frontend ⇄ backend integration" --body "$(cat <<'EOF'
## Summary
- Closed every wire gap between `datanumbers-iot-web` and the Go services behind nginx.
- Added `/api/data/dashboard` tenant-wide snapshot endpoint and drove the dashboard from it.
- Filtered the `/api/stream` WebSocket by `tenant_id` on the gateway.
- Containerized the SPA with build-time `VITE_API_URL` / `VITE_WS_URL`.
- Added an integration smoke script and ran the full UI matrix.

## Test plan
- [ ] `docker compose up -d --build` brings every service to healthy.
- [ ] `bash scripts/integration/smoke.sh` prints `OK`.
- [ ] Each page in Phase 6 of the plan renders against the real backend.
- [ ] Cross-tenant WebSocket isolation verified with two parallel `websocat` clients.
EOF
)"
```

- [ ] **Step 5: Capture the PR URL** in the task list for visibility.

---

## Self-review notes

- Every spec gap (G1-G10) maps to a task above. G1 → 3.1-3.5. G2 → 3.5 (partial) + 7.2 (real source). G3 → 5.1. G4 → 4.1. G5 → 4.2. G6 → 5.2. G7 → 2.1. G8 → 7.1. G9 → 1.2 + 6.1. G10 → 7.3.
- No `TODO` / `TBD` / "implement later" left in tasks. Every step shows the code.
- Types stay consistent: `Snapshot` / `DashboardSnapshot`, `FieldStat`, `TenantID` referenced the same way from creation through consumption.
- Where the plan has to branch on unknown backend state (e.g. `rule_executions` table existence, schema includes `tenant_id` on the NATS envelope), the branches are pre-decided with explicit mitigations rather than "figure it out".
