package cleanup

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Kimbohlovette/integration-testing-go/internal/db"
	"github.com/Kimbohlovette/integration-testing-go/internal/events"
	"github.com/Kimbohlovette/integration-testing-go/internal/orders"
	"github.com/Kimbohlovette/integration-testing-go/internal/testenv"
)

// now is the moment the job "runs" in these tests: 02:00 in Douala.
var now = time.Date(2026, 11, 28, 1, 0, 0, 0, time.UTC)

type fakePublisher struct {
	mu        sync.Mutex
	cancelled []string
}

func (p *fakePublisher) Publish(_ context.Context, e events.Event) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.cancelled = append(p.cancelled, e.OrderID)
	return nil
}

// newJob returns a job working on a real orders database (the real schema
// from the orders service).
func newJob(t *testing.T) (*Job, *pgxpool.Pool, *fakePublisher) {
	t.Helper()
	pool, err := db.Open(context.Background(), testenv.NewDatabase(t), orders.Schema)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	pub := &fakePublisher{}
	return &Job{DB: pool, Events: pub, MaxAge: 24 * time.Hour}, pool, pub
}

// addOrder adds an order that was created `age` before now.
func addOrder(t *testing.T, pool *pgxpool.Pool, id, status string, age time.Duration) {
	t.Helper()
	_, err := pool.Exec(context.Background(), `
		INSERT INTO orders (id, user_id, item, quantity, status, created_at)
		VALUES ($1, 'user-7', 'apple', 1, $2, $3)`, id, status, now.Add(-age))
	if err != nil {
		t.Fatal(err)
	}
}

func statusOf(t *testing.T, pool *pgxpool.Pool, id string) string {
	t.Helper()
	var status string
	if err := pool.QueryRow(context.Background(), `SELECT status FROM orders WHERE id = $1`, id).Scan(&status); err != nil {
		t.Fatal(err)
	}
	return status
}

// Cron may start the job twice (Kubernetes says so about CronJobs), and
// people rerun jobs by hand. The second run must change nothing.
func TestRunTwiceGivesTheSameResult(t *testing.T) {
	job, pool, pub := newJob(t)
	for _, id := range []string{"old-1", "old-2", "old-3"} {
		addOrder(t, pool, id, "unpaid", 25*time.Hour)
	}
	addOrder(t, pool, "new", "unpaid", time.Hour)
	addOrder(t, pool, "old-but-paid", "paid", 30*time.Hour)

	first, err := job.Run(t.Context(), now)
	if err != nil {
		t.Fatal(err)
	}
	second, err := job.Run(t.Context(), now.Add(time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	if first.Cancelled != 3 || second.Cancelled != 0 {
		t.Fatalf("cancelled %d then %d, want 3 then 0", first.Cancelled, second.Cancelled)
	}

	want := map[string]string{"old-1": "cancelled", "old-2": "cancelled", "old-3": "cancelled", "new": "unpaid", "old-but-paid": "paid"}
	for id, status := range want {
		if got := statusOf(t, pool, id); got != status {
			t.Errorf("%s: status %q, want %q", id, got, status)
		}
	}
	if len(pub.cancelled) != 3 {
		t.Errorf("published %d order.cancelled events, want 3", len(pub.cancelled))
	}
}

// A slow run can still be going when the next one starts. Only one copy may
// do the work.
func TestOnlyOneCopyRunsAtATime(t *testing.T) {
	job, pool, _ := newJob(t)
	addOrder(t, pool, "old", "unpaid", 25*time.Hour)

	// Pause the first copy inside its run, while it holds the lock.
	inside, release := make(chan struct{}), make(chan struct{})
	letGo := sync.OnceFunc(func() { close(release) })
	defer letGo() // if the test fails early, don't leave the first copy stuck
	var once sync.Once
	job.beforeBatch = func(int) error {
		once.Do(func() { close(inside) })
		<-release
		return nil
	}
	type outcome struct {
		res Result
		err error
	}
	first := make(chan outcome, 1)
	go func() {
		res, err := job.Run(context.Background(), now)
		first <- outcome{res, err}
	}()
	<-inside

	second := &Job{DB: pool, Events: &fakePublisher{}, MaxAge: 24 * time.Hour}
	res, err := second.Run(t.Context(), now)
	if err != nil {
		t.Fatal(err)
	}
	if !res.Skipped || res.Cancelled != 0 {
		t.Fatalf("the second copy ran too: %+v", res)
	}

	letGo()
	if got := <-first; got.err != nil || got.res.Cancelled != 1 {
		t.Fatalf("first copy: %+v, %v; want 1 cancelled", got.res, got.err)
	}
}

// The job works in small batches, each saved on its own. If it crashes
// halfway, no order is half done, and the next run finishes the rest.
func TestCrashHalfwayTheNextRunFinishes(t *testing.T) {
	job, pool, pub := newJob(t)
	job.BatchSize = 2
	for _, id := range []string{"a", "b", "c", "d", "e"} {
		addOrder(t, pool, id, "unpaid", 25*time.Hour)
	}

	job.beforeBatch = func(batch int) error {
		if batch == 2 {
			return errors.New("the job crashed")
		}
		return nil
	}
	res, err := job.Run(t.Context(), now)
	if err == nil || res.Cancelled != 2 {
		t.Fatalf("first run: %+v, %v; want a crash after 2 cancelled", res, err)
	}

	job.beforeBatch = nil
	res, err = job.Run(t.Context(), now)
	if err != nil || res.Cancelled != 3 {
		t.Fatalf("second run: %+v, %v; want 3 cancelled", res, err)
	}
	if len(pub.cancelled) != 5 {
		t.Fatalf("published %d order.cancelled events, want 5 (one per order)", len(pub.cancelled))
	}
}

// Test the edges: just under and just over 24 hours.
func TestOnlyOrdersUnpaidForMoreThan24HoursAreCancelled(t *testing.T) {
	job, pool, _ := newJob(t)
	addOrder(t, pool, "23h59m", "unpaid", 23*time.Hour+59*time.Minute)
	addOrder(t, pool, "24h01m", "unpaid", 24*time.Hour+time.Minute)

	if _, err := job.Run(t.Context(), now); err != nil {
		t.Fatal(err)
	}
	if got := statusOf(t, pool, "23h59m"); got != "unpaid" {
		t.Errorf("23h59m old: %q, want unpaid", got)
	}
	if got := statusOf(t, pool, "24h01m"); got != "cancelled" {
		t.Errorf("24h01m old: %q, want cancelled", got)
	}
}

// The job runs at 02:00 shop time. Douala is UTC+1, so that's 01:00 UTC.
// Code that assumed UTC would run an hour late.
func TestNextRunIsTwoAMInDouala(t *testing.T) {
	douala, err := time.LoadLocation("Africa/Douala")
	if err != nil {
		t.Fatal(err)
	}
	twoAM := Clock{Hour: 2}

	tests := []struct {
		name        string
		after, want time.Time
	}{
		{"01:30 in Douala runs the same night",
			time.Date(2026, 11, 28, 0, 30, 0, 0, time.UTC), time.Date(2026, 11, 28, 1, 0, 0, 0, time.UTC)},
		{"exactly 02:00 runs tomorrow",
			time.Date(2026, 11, 28, 1, 0, 0, 0, time.UTC), time.Date(2026, 11, 29, 1, 0, 0, 0, time.UTC)},
		{"23:30 UTC is already the next day in Douala",
			time.Date(2026, 11, 28, 23, 30, 0, 0, time.UTC), time.Date(2026, 11, 29, 1, 0, 0, 0, time.UTC)},
	}
	for _, tt := range tests {
		if got := NextRun(tt.after, twoAM, douala); !got.Equal(tt.want) {
			t.Errorf("%s: got %s, want %s", tt.name, got.UTC().Format(time.RFC3339), tt.want.Format(time.RFC3339))
		}
	}
}
