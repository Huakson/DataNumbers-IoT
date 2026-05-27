package dashboard

import (
	"context"
	"errors"
	"testing"
	"time"
)

type mockRepo struct {
	tempStat, humidityStat FieldStat
	messages, rulesFired   int64
	failOn                 string
}

func (m *mockRepo) FieldStat(_ context.Context, _ string, field string, _ time.Duration, _ int) (FieldStat, error) {
	if m.failOn == "fieldstat" {
		return FieldStat{}, errors.New("boom")
	}
	switch field {
	case "temperature":
		return m.tempStat, nil
	case "humidity":
		return m.humidityStat, nil
	}
	return FieldStat{}, nil
}

func (m *mockRepo) MessageCount(_ context.Context, _ string, _ time.Duration) (int64, error) {
	if m.failOn == "messages" {
		return 0, errors.New("boom")
	}
	return m.messages, nil
}

func (m *mockRepo) RulesFiredCount(_ context.Context, _ string, _ time.Duration) (int64, error) {
	if m.failOn == "rules" {
		return 0, errors.New("boom")
	}
	return m.rulesFired, nil
}

func TestSnapshot_Empty(t *testing.T) {
	svc := NewService(&mockRepo{})
	got, err := svc.Snapshot(context.Background(), "tenant-x", 24*time.Hour)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got.Temperature.Samples != 0 {
		t.Fatalf("samples: want 0 got %d", got.Temperature.Samples)
	}
	if got.Messages24h != 0 {
		t.Fatalf("messages: want 0 got %d", got.Messages24h)
	}
	if got.RulesFired24h != 0 {
		t.Fatalf("rules: want 0 got %d", got.RulesFired24h)
	}
	if got.Window != (24 * time.Hour).String() {
		t.Fatalf("window mismatch: %s", got.Window)
	}
}

func TestSnapshot_FullData(t *testing.T) {
	repo := &mockRepo{
		tempStat:     FieldStat{Avg: 25.3, Min: 20.1, Max: 30.0, Samples: 600, Spark: []float64{25, 26}},
		humidityStat: FieldStat{Avg: 62.0, Samples: 580},
		messages:     3200,
		rulesFired:   6,
	}
	svc := NewService(repo)

	got, err := svc.Snapshot(context.Background(), "tenant-x", 24*time.Hour)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got.Temperature.Avg != 25.3 {
		t.Fatalf("temp avg: %v", got.Temperature.Avg)
	}
	if len(got.Temperature.Spark) != 2 {
		t.Fatalf("spark len: %d", len(got.Temperature.Spark))
	}
	if got.Messages24h != 3200 {
		t.Fatalf("messages: %d", got.Messages24h)
	}
	if got.RulesFired24h != 6 {
		t.Fatalf("rules: %d", got.RulesFired24h)
	}
	if got.GeneratedAt.IsZero() {
		t.Fatal("generated_at should be set")
	}
}

func TestSnapshot_PropagatesErrors(t *testing.T) {
	cases := []string{"fieldstat", "messages", "rules"}
	for _, c := range cases {
		t.Run(c, func(t *testing.T) {
			svc := NewService(&mockRepo{failOn: c})
			_, err := svc.Snapshot(context.Background(), "tenant-x", 24*time.Hour)
			if err == nil {
				t.Fatalf("expected error for %s", c)
			}
		})
	}
}

func TestIntervalString_Default(t *testing.T) {
	if got := intervalString(0); got != "24h0m0s" {
		t.Fatalf("default interval: %q", got)
	}
	if got := intervalString(1 * time.Hour); got != "1h0m0s" {
		t.Fatalf("1h interval: %q", got)
	}
}
