// Command load measures the platform with the fake model, in a Compose project of its own.
//
//	go run ./internal/testing/load steady    # 50 submissions/s for 10 minutes on 2 workers
//	go run ./internal/testing/load ramp      # rising rates on 1 worker, to find where it saturates
//	go run ./internal/testing/load workers   # throughput of 1, 2 and 4 workers on a waiting backlog
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"maps"
	"net/http"
	"os"
	"os/signal"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/lib/auth"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/testing/stack"
)

const (
	tenant = "load"
	users  = 100 // the rate limit is 10 requests/s for each user
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	err := run(ctx, os.Args[1:])
	stop()
	if err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string) (err error) {
	flags := flag.NewFlagSet("load", flag.ContinueOnError)
	rate := flags.Int("rate", 50, "steady: submissions per second")
	duration := flags.Duration("duration", 10*time.Minute, "steady: how long")
	counts := flags.String("counts", "1,2,4", "workers: worker containers to compare")
	workers := flags.Int("workers", 2, "steady: worker containers")
	backlog := flags.Int("backlog", 4000, "workers: runs that wait before the workers start")
	if len(args) == 0 {
		return errors.New("usage: load steady|ramp|workers [flags]")
	}
	if err = flags.Parse(args[1:]); err != nil {
		return err
	}
	if err = stack.Up(ctx); err != nil {
		return err
	}
	defer func() { err = errors.Join(err, stack.Down(context.WithoutCancel(ctx))) }()
	l, err := newLoad(ctx)
	if err != nil {
		return err
	}
	defer l.db.Close()

	switch args[0] {
	case "steady":
		if err = l.scale(ctx, *workers); err != nil {
			return err
		}
		if err = l.phase(ctx, *rate, 10*time.Second, nil); err != nil { // warm up
			return err
		}
		return l.phase(ctx, *rate, *duration, os.Stdout)
	case "ramp":
		if err = l.scale(ctx, 1); err != nil {
			return err
		}
		if err = l.phase(ctx, 20, 10*time.Second, nil); err != nil {
			return err
		}
		for _, r := range []int{25, 50, 75, 100, 125, 150} {
			if err = l.phase(ctx, r, 40*time.Second, os.Stdout); err != nil {
				return err
			}
		}
		return nil
	case "workers":
		for s := range strings.SplitSeq(*counts, ",") {
			n, err := strconv.Atoi(s)
			if err != nil {
				return err
			}
			if err = l.drain(ctx, n, *backlog); err != nil {
				return err
			}
		}
		return nil
	}
	return fmt.Errorf("unknown test %q", args[0])
}

type load struct {
	db     *pgxpool.Pool
	client *http.Client
	tokens []string
	next   int
}

func newLoad(ctx context.Context) (*load, error) {
	db, err := pgxpool.New(ctx, stack.Postgres)
	if err != nil {
		return nil, err
	}
	// The default quotas would stop the test, which is their purpose.
	_, err = db.Exec(ctx, `INSERT INTO tenants (id, name, max_active_runs, max_daily_cost_nano_usd) VALUES ($1, $1, 1000000, 1000000000000000)`, tenant)
	if err != nil {
		return nil, fmt.Errorf("create tenant: %w", err)
	}
	if _, err = db.Exec(ctx, "CREATE EXTENSION pg_stat_statements"); err != nil {
		return nil, err
	}
	issuer, err := stack.Issuer()
	if err != nil {
		return nil, err
	}
	l := &load{db: db, client: &http.Client{Timeout: 10 * time.Second, Transport: &http.Transport{MaxIdleConnsPerHost: 500, MaxConnsPerHost: 500}}}
	for i := range users {
		token, err := issuer.Issue(auth.Identity{TenantID: tenant, UserID: "u" + strconv.Itoa(i), Role: auth.RoleCustomer}, 2*time.Hour)
		if err != nil {
			return nil, err
		}
		l.tokens = append(l.tokens, token)
	}
	for deadline := time.Now().Add(time.Minute); ; time.Sleep(200 * time.Millisecond) {
		if status := l.get(ctx, "/executions"); status == http.StatusOK {
			return l, nil
		} else if time.Now().After(deadline) {
			return nil, fmt.Errorf("the API is not ready: status %d", status)
		}
	}
}

func (l *load) scale(ctx context.Context, workers int) error {
	_, err := stack.Compose(ctx, "up", "-d", "--no-recreate", "--scale", "worker="+strconv.Itoa(workers), "worker")
	return err
}

func (l *load) get(ctx context.Context, path string) int {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, stack.API+path, nil)
	if err != nil {
		return 0
	}
	return l.do(req, 0)
}

func (l *load) do(req *http.Request, user int) int {
	req.Header.Set("Authorization", "Bearer "+l.tokens[user])
	res, err := l.client.Do(req)
	if err != nil {
		return 0
	}
	defer func() { _ = res.Body.Close() }()
	_, _ = io.Copy(io.Discard, res.Body)
	return res.StatusCode
}

func (l *load) submit(ctx context.Context, n int) int {
	user := n % users
	body, err := json.Marshal(map[string]any{
		"agent": "support-resolution",
		"input": map[string]string{"order_id": fmt.Sprintf("ord_late40_u%d_%d", user, n), "message": "My order was late."},
	})
	if err != nil {
		return 0
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, stack.API+"/executions", bytes.NewReader(body))
	if err != nil {
		return 0
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", "load-"+strconv.Itoa(n))
	return l.do(req, user)
}

// send submits at a constant rate, whatever the answers do. Latency counts from the moment a request was
// due, so a slow server cannot hide its own delay by slowing the test down.
func (l *load) send(ctx context.Context, rate int, duration time.Duration) (latencies []time.Duration, statuses map[int]int) {
	total := int(duration.Seconds() * float64(rate))
	latencies, statuses = make([]time.Duration, total), map[int]int{}
	var mu sync.Mutex
	var wg sync.WaitGroup
	start := time.Now()
	for i := range total {
		due := start.Add(time.Duration(i) * time.Second / time.Duration(rate))
		time.Sleep(time.Until(due))
		if ctx.Err() != nil {
			break
		}
		l.next++
		n := l.next
		wg.Go(func() {
			status := l.submit(ctx, n)
			latencies[i] = time.Since(due)
			mu.Lock()
			statuses[status]++
			mu.Unlock()
		})
	}
	wg.Wait()
	slices.Sort(latencies)
	return latencies, statuses
}

func percentile(sorted []time.Duration, p float64) time.Duration {
	return sorted[min(len(sorted)-1, int(p*float64(len(sorted))))].Round(100 * time.Microsecond)
}

// phase submits at one rate, waits until all runs have ended, and reports.
func (l *load) phase(ctx context.Context, rate int, duration time.Duration, out io.Writer) error {
	var since time.Time
	if err := l.db.QueryRow(ctx, "SELECT now()").Scan(&since); err != nil {
		return err
	}
	usage := watch(ctx)
	latencies, statuses := l.send(ctx, rate, duration)
	var open int
	if err := l.db.QueryRow(ctx, "SELECT count(*) FROM executions WHERE tenant_id = $1 AND finished_at IS NULL", tenant).Scan(&open); err != nil {
		return err
	}
	cpu := usage()
	if err := l.settle(ctx); err != nil {
		return err
	}
	if out == nil {
		return nil
	}
	fmt.Fprintf(out, "\n== %d submissions/s for %s\n", rate, duration)
	fmt.Fprintf(out, "submissions by status: %v\n", statuses)
	fmt.Fprintf(out, "submission latency:    p50 %s  p95 %s  p99 %s  max %s\n",
		percentile(latencies, .5), percentile(latencies, .95), percentile(latencies, .99), percentile(latencies, 1))
	fmt.Fprintf(out, "open runs at the end:  %d\n", open)
	if err := l.report(ctx, out, since); err != nil {
		return err
	}
	fmt.Fprintf(out, "CPU, mean of cores:    %s\n", cpu)
	return nil
}

func (l *load) settle(ctx context.Context) error {
	for deadline := time.Now().Add(5 * time.Minute); ; time.Sleep(time.Second) {
		var open int
		if err := l.db.QueryRow(ctx, "SELECT count(*) FROM executions WHERE tenant_id = $1 AND finished_at IS NULL", tenant).Scan(&open); err != nil {
			return err
		}
		if open == 0 {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("%d runs did not end in 5 minutes", open)
		}
	}
}

func (l *load) report(ctx context.Context, out io.Writer, since time.Time) error {
	var runs, completed, recovered, steps int
	var queue, took []float64
	err := l.db.QueryRow(ctx, `
		SELECT count(*), count(*) FILTER (WHERE state = 'COMPLETED'), coalesce(sum(steps), 0),
			percentile_cont(ARRAY[.5, .95, .99, 1]) WITHIN GROUP (ORDER BY extract(epoch FROM finished_at - created_at)::float8)
		FROM executions WHERE tenant_id = $1 AND created_at >= $2`, tenant, since).Scan(&runs, &completed, &steps, &took)
	if err != nil {
		return fmt.Errorf("read runs: %w", err)
	}
	err = l.db.QueryRow(ctx, `
		SELECT percentile_cont(ARRAY[.5, .95, .99, 1]) WITHIN GROUP (ORDER BY extract(epoch FROM s.created_at - e.created_at)::float8),
			(SELECT count(DISTINCT execution_id) FROM execution_events WHERE tenant_id = $1 AND type = 'execution.recovered' AND created_at >= $2)
		FROM executions e JOIN execution_events s ON s.execution_id = e.id AND s.type = 'execution.started'
		WHERE e.tenant_id = $1 AND e.created_at >= $2`, tenant, since).Scan(&queue, &recovered)
	if err != nil {
		return fmt.Errorf("read events: %w", err)
	}
	seconds := func(v []float64) string {
		return fmt.Sprintf("p50 %.2f s  p95 %.2f s  p99 %.2f s  max %.2f s", v[0], v[1], v[2], v[3])
	}
	fmt.Fprintf(out, "queue delay:           %s\n", seconds(queue))
	fmt.Fprintf(out, "run duration:          %s\n", seconds(took))
	fmt.Fprintf(out, "runs:                  %d, completed %d, not completed %d, recovered %d, steps %d\n", runs, completed, runs-completed, recovered, steps)
	return l.checkRefunds(ctx, out)
}

// checkRefunds compares every refund that was paid since the start with the runs. Each run is entitled to one.
func (l *load) checkRefunds(ctx context.Context, out io.Writer) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, stack.Fakes+"/refunds", nil)
	if err != nil {
		return err
	}
	res, err := l.client.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = res.Body.Close() }()
	var paid struct {
		Refunds []struct {
			Refund struct {
				Order string `json:"order_id"`
			} `json:"refund"`
		} `json:"refunds"`
	}
	if err = json.NewDecoder(res.Body).Decode(&paid); err != nil {
		return err
	}
	orders := map[string]bool{}
	for _, r := range paid.Refunds {
		orders[r.Refund.Order] = true
	}
	var recorded int
	if err = l.db.QueryRow(ctx, "SELECT count(*) FROM tool_calls WHERE tenant_id = $1 AND tool = 'issue_refund' AND state = 'SUCCEEDED'", tenant).Scan(&recorded); err != nil {
		return err
	}
	// The fake services fail for 5% of the requests, so now and then every retry fails and the customer gets an apology.
	var without, failedTools int
	err = l.db.QueryRow(ctx, `
		SELECT count(*), count(*) FILTER (WHERE EXISTS (SELECT 1 FROM execution_events v WHERE v.execution_id = e.id AND v.type = 'tool.failed'))
		FROM executions e WHERE tenant_id = $1 AND NOT EXISTS (
			SELECT 1 FROM tool_calls c WHERE c.execution_id = e.id AND c.tool = 'issue_refund' AND c.state = 'SUCCEEDED')`, tenant).Scan(&without, &failedTools)
	if err != nil {
		return err
	}
	fmt.Fprintf(out, "runs without a refund: %d, of which %d had a failed service call\n", without, failedTools)
	fmt.Fprintf(out, "refunds since start:   %d paid, %d recorded, %d orders paid twice\n", len(paid.Refunds), recorded, len(paid.Refunds)-len(orders))
	return nil
}

// drain measures how fast n workers finish a backlog. The first and last tenth are left out, because the
// workers are starting or running out of work.
func (l *load) drain(ctx context.Context, n, backlog int) error {
	if _, err := stack.Compose(ctx, "stop", "worker"); err != nil {
		return err
	}
	var since time.Time
	if err := l.db.QueryRow(ctx, "SELECT now()").Scan(&since); err != nil {
		return err
	}
	const rate = 150
	if _, statuses := l.send(ctx, rate, time.Duration(backlog)*time.Second/rate); statuses[http.StatusAccepted] < backlog*9/10 {
		return fmt.Errorf("the backlog was not accepted: %v", statuses)
	}
	if _, err := stack.Compose(ctx, "up", "-d", "--force-recreate", "--no-deps", "--scale", "worker="+strconv.Itoa(n), "worker"); err != nil {
		return err
	}
	if _, err := l.db.Exec(ctx, "SELECT pg_stat_statements_reset()"); err != nil {
		return err
	}
	usage := watch(ctx)
	if err := l.settle(ctx); err != nil {
		return err
	}
	cpu := usage()
	var runs, steps int
	var seconds float64
	err := l.db.QueryRow(ctx, `
		SELECT count(*), sum(steps), extract(epoch FROM max(finished_at) - min(finished_at))::float8
		FROM (SELECT steps, finished_at, ntile(10) OVER (ORDER BY finished_at) AS part FROM executions WHERE tenant_id = $1 AND created_at >= $2) e
		WHERE part BETWEEN 2 AND 9`, tenant, since).Scan(&runs, &steps, &seconds)
	if err != nil {
		return err
	}
	fmt.Printf("\n== %d workers, backlog of %d runs\nthroughput: %.1f runs/s, %.0f steps/s (%d runs in %.1f s)\nCPU, mean of cores: %s\n",
		n, backlog, float64(runs)/seconds, float64(steps)/seconds, runs, seconds, cpu)
	if err = l.statements(ctx, os.Stdout); err != nil {
		return err
	}
	return l.checkRefunds(ctx, os.Stdout)
}

// statements lists what the database spent its time on.
func (l *load) statements(ctx context.Context, out io.Writer) error {
	rows, err := l.db.Query(ctx, `
		SELECT total_exec_time / 1000, calls, mean_exec_time, left(regexp_replace(query, '\s+', ' ', 'g'), 110)
		FROM pg_stat_statements ORDER BY total_exec_time DESC LIMIT 8`)
	if err != nil {
		return err
	}
	defer rows.Close()
	fmt.Fprintln(out, "database time by statement:")
	for rows.Next() {
		var total, mean float64
		var calls int64
		var query string
		if err = rows.Scan(&total, &calls, &mean, &query); err != nil {
			return err
		}
		fmt.Fprintf(out, "  %6.1f s  %7d calls  %7.3f ms  %s\n", total, calls, mean, query)
	}
	return rows.Err()
}

// watch samples the CPU use of all containers on this machine, so that the report shows what limits the
// platform and how much other work the machine did. The returned function stops it and gives the means.
func watch(ctx context.Context) func() string {
	ctx, cancel := context.WithCancel(ctx)
	sums, samples := map[string]float64{}, 0
	done := make(chan struct{})
	go func() {
		defer close(done)
		for ctx.Err() == nil {
			out, err := stack.Docker(ctx, "stats", "--no-stream", "--format", "{{.Name}} {{.CPUPerc}}")
			if err != nil {
				continue
			}
			samples++
			for line := range strings.Lines(out) {
				name, percent, _ := strings.Cut(strings.TrimSpace(line), " ")
				v, err := strconv.ParseFloat(strings.TrimSuffix(percent, "%"), 64)
				if err != nil {
					continue
				}
				service, ours := strings.CutPrefix(name, strings.TrimSuffix(stack.Container("", 0), "--0")+"-")
				if !ours {
					service = "other projects-"
				}
				sums[service[:strings.LastIndex(service, "-")]] += v / 100
			}
		}
	}()
	return func() string {
		cancel()
		<-done
		var parts []string
		for _, name := range slices.Sorted(maps.Keys(sums)) {
			parts = append(parts, fmt.Sprintf("%s %.2f", name, sums[name]/float64(max(samples, 1))))
		}
		return strings.Join(parts, ", ")
	}
}
