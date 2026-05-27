package dashboard

import (
	"context"
	"database/sql"
	"encoding/json"
	"time"
)

type FieldStat struct {
	Avg     float64   `json:"avg"`
	Min     float64   `json:"min"`
	Max     float64   `json:"max"`
	Samples int64     `json:"samples"`
	Spark   []float64 `json:"spark"`
}

type Snapshot struct {
	Window        string    `json:"window"`
	GeneratedAt   time.Time `json:"generated_at"`
	Temperature   FieldStat `json:"temperature"`
	Humidity      FieldStat `json:"humidity"`
	Messages24h   int64     `json:"messages_24h"`
	RulesFired24h int64     `json:"rules_fired_24h"`
}

type Repo interface {
	FieldStat(ctx context.Context, tenantID, field string, window time.Duration, sparkPoints int) (FieldStat, error)
	MessageCount(ctx context.Context, tenantID string, window time.Duration) (int64, error)
	RulesFiredCount(ctx context.Context, tenantID string, window time.Duration) (int64, error)
}

type Service struct {
	repo Repo
}

func NewService(repo Repo) *Service {
	return &Service{repo: repo}
}

func (s *Service) Snapshot(ctx context.Context, tenantID string, window time.Duration) (Snapshot, error) {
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

type PgRepo struct {
	db *sql.DB
}

func NewPgRepo(db *sql.DB) *PgRepo {
	return &PgRepo{db: db}
}

const fieldStatSQL = `
WITH window_data AS (
  SELECT time, (payload->>$2)::numeric AS v
  FROM data_management.devices_data
  WHERE tenant_id = $1::uuid
    AND time >= now() - $3::interval
    AND jsonb_typeof(payload->$2) = 'number'
),
ordered AS (
  SELECT v FROM window_data ORDER BY time DESC LIMIT $4
)
SELECT
  COALESCE(AVG(v)::float8, 0)            AS avg,
  COALESCE(MIN(v)::float8, 0)            AS min,
  COALESCE(MAX(v)::float8, 0)            AS max,
  (SELECT COUNT(*) FROM window_data)     AS samples,
  COALESCE(
    (SELECT to_jsonb(array_agg(v::float8))::text FROM ordered),
    '[]'
  )                                      AS spark_json
FROM window_data;
`

func (r *PgRepo) FieldStat(ctx context.Context, tenantID, field string, window time.Duration, sparkPoints int) (FieldStat, error) {
	if sparkPoints <= 0 {
		sparkPoints = 24
	}
	row := r.db.QueryRowContext(ctx, fieldStatSQL, tenantID, field, intervalString(window), sparkPoints)
	var (
		s         FieldStat
		sparkJSON string
	)
	if err := row.Scan(&s.Avg, &s.Min, &s.Max, &s.Samples, &sparkJSON); err != nil {
		return FieldStat{}, err
	}
	if sparkJSON != "" {
		if err := json.Unmarshal([]byte(sparkJSON), &s.Spark); err != nil {
			s.Spark = nil
		}
	}
	return s, nil
}

const msgCountSQL = `
SELECT count(*)
FROM data_management.devices_data
WHERE tenant_id = $1::uuid AND time >= now() - $2::interval;
`

func (r *PgRepo) MessageCount(ctx context.Context, tenantID string, window time.Duration) (int64, error) {
	var n int64
	if err := r.db.QueryRowContext(ctx, msgCountSQL, tenantID, intervalString(window)).Scan(&n); err != nil {
		return 0, err
	}
	return n, nil
}

const rulesFiredSQL = `
SELECT count(*)
FROM automation.rule_executions
WHERE tenant_id = $1::uuid
  AND fired_at >= now() - $2::interval;
`

func (r *PgRepo) RulesFiredCount(ctx context.Context, tenantID string, window time.Duration) (int64, error) {
	var n int64
	if err := r.db.QueryRowContext(ctx, rulesFiredSQL, tenantID, intervalString(window)).Scan(&n); err != nil {
		return 0, err
	}
	return n, nil
}

func intervalString(d time.Duration) string {
	if d <= 0 {
		d = 24 * time.Hour
	}
	return d.String()
}
