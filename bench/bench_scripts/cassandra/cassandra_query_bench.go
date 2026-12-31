package main

import (
	"bufio"
	"context"
	"flag"
	"fmt"
	"math"
	"math/rand"
	"net"
	"os"
	"os/signal"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/gocql/gocql"
)

const nsPerSecond int64 = 1_000_000_000

type options struct {
	addr                    string
	keyspace                string
	workers                 int
	duration                time.Duration
	queryMode               string
	windowHours             int64
	stepSeconds             int64
	data                    string
	maxHostID               int
	cpuLP                   string
	googleMaxMachineBucket  int
	alibabaMaxMachineBucket int
	bucketMin               int
	timeout                 time.Duration
	fetchSize               int
	consistency             string
	ordered                 bool
	ascending               bool
	startNS                 int64
	endNS                   int64
}

type datasetConfig struct {
	data        string
	table       string
	measurement string
	field       string
	valueType   string
	startNS     int64
	endNS       int64
}

type benchmarkStats struct {
	mu           sync.Mutex
	success      int64
	failed       int64
	rowsTotal    int64
	latenciesNS  []int64
	errorSamples []string
}

type latencySummary struct {
	count int
	avg   float64
	min   float64
	med   float64
	p90   float64
	p95   float64
	p99   float64
	p999  float64
	p9999 float64
	max   float64
}

type dateRange struct {
	date    string
	startNS int64
	endNS   int64
}

func main() {
	if len(os.Args) > 1 && os.Args[1] == "load" {
		if err := runLoader(os.Args[2:]); err != nil {
			exitWithError(err)
		}
		return
	}
	opts := parseFlags()

	ds, err := datasetFor(opts.data)
	if err != nil {
		exitWithError(err)
	}
	if opts.startNS >= 0 {
		ds.startNS = opts.startNS
	}
	if opts.endNS >= 0 {
		ds.endNS = opts.endNS
	}

	if err := validateOptions(opts, ds); err != nil {
		exitWithError(err)
	}

	var cpuTags map[string]string
	if opts.data == "cpu-only" {
		cpuTags, err = loadCPUTags(opts.cpuLP, opts.maxHostID)
		if err != nil {
			exitWithError(err)
		}
		if err := validateCPUTags(cpuTags, opts.maxHostID); err != nil {
			exitWithError(err)
		}
	}

	hosts, port, err := parseAddr(opts.addr)
	if err != nil {
		exitWithError(err)
	}

	consistency, err := gocql.ParseConsistencyWrapper(opts.consistency)
	if err != nil {
		exitWithError(fmt.Errorf("invalid CONSISTENCY %q: %w", opts.consistency, err))
	}

	cluster := gocql.NewCluster(hosts...)
	cluster.Port = port
	cluster.Keyspace = opts.keyspace
	cluster.Timeout = opts.timeout
	cluster.Consistency = consistency

	session, err := cluster.CreateSession()
	if err != nil {
		exitWithError(fmt.Errorf("create Cassandra session: %w", err))
	}
	defer session.Close()

	cql := buildCQL(ds.table, opts.ordered, opts.ascending)
	runBenchmark(opts, ds, cpuTags, session, consistency, cql)
}

func parseFlags() options {
	var opts options

	flag.StringVar(&opts.addr, "ADDR", "127.0.0.1:9042", "Cassandra address in ip:port form")
	flag.StringVar(&opts.keyspace, "KEYSPACE", "tsbs_flush", "Cassandra keyspace")
	flag.IntVar(&opts.workers, "WORKERS", 5, "Number of concurrent query goroutines")
	flag.DurationVar(&opts.duration, "DURATION", 50*time.Second, "Benchmark duration, for example 50s, 10m, 1h")
	flag.StringVar(&opts.queryMode, "QUERY_MODE", "range", "Query mode: range or point")
	flag.Int64Var(&opts.windowHours, "WINDOW_HOURS", 10, "Range query window size in hours")
	flag.Int64Var(&opts.stepSeconds, "STEP_SECONDS", 1, "Random start time step in seconds")
	flag.StringVar(&opts.data, "DATA", "cpu-only", "Dataset: cpu-only, google, or alibaba")
	flag.IntVar(&opts.maxHostID, "max_host_id", 999, "Max host id for DATA=cpu-only")
	flag.StringVar(&opts.cpuLP, "cpu_lp", "", "Input LP file for DATA=cpu-only")
	flag.IntVar(&opts.googleMaxMachineBucket, "google_max_machine_bucket", 1000, "Max machine_bucket for DATA=google")
	flag.IntVar(&opts.alibabaMaxMachineBucket, "alibaba_max_machine_bucket", 1999, "Max machine_bucket for DATA=alibaba")
	flag.IntVar(&opts.bucketMin, "bucket_min", -1, "Minimum bucket (default 1 for Google, 0 for Alibaba)")
	flag.DurationVar(&opts.timeout, "timeout", 30*time.Second, "Single Cassandra query timeout")
	flag.IntVar(&opts.fetchSize, "fetch_size", 50000, "gocql fetch size")
	flag.StringVar(&opts.consistency, "CONSISTENCY", "ONE", "Cassandra consistency level")
	flag.BoolVar(&opts.ordered, "ordered", true, "Request ordered clustering results")
	flag.BoolVar(&opts.ascending, "ascending", true, "Use ascending time order when ordered=true")
	flag.Int64Var(&opts.startNS, "START_NS", -1, "Override dataset default START_NS")
	flag.Int64Var(&opts.endNS, "END_NS", -1, "Exclusive end of the dataset in nanoseconds")

	flag.Parse()
	opts.data = strings.ToLower(strings.TrimSpace(opts.data))
	if opts.bucketMin < 0 {
		opts.bucketMin = 0
		if opts.data == "google" {
			opts.bucketMin = 1
		}
	}
	opts.queryMode = strings.ToLower(strings.TrimSpace(opts.queryMode))
	opts.consistency = strings.ToUpper(strings.TrimSpace(opts.consistency))
	return opts
}

func datasetFor(data string) (datasetConfig, error) {
	switch data {
	case "cpu-only":
		return datasetConfig{
			data:        "cpu-only",
			table:       "series_bigint",
			measurement: "cpu",
			field:       "usage_system",
			valueType:   "bigint",
			startNS:     1_767_225_600_000_000_000,
			endNS:       1_767_312_000_000_000_000,
		}, nil
	case "google":
		return datasetConfig{
			data:        "google",
			table:       "series_double",
			measurement: "task_usage",
			field:       "cpu_rate",
			valueType:   "double",
			startNS:     600 * nsPerSecond,
			endNS:       100824 * nsPerSecond,
		}, nil
	case "alibaba":
		return datasetConfig{
			data:        "alibaba",
			table:       "series_double",
			measurement: "alibaba_machine_usage",
			field:       "cpu_util_percent",
			valueType:   "double",
			startNS:     1_767_225_600_000_000_000,
			endNS:       1_767_916_800_000_000_000,
		}, nil
	default:
		return datasetConfig{}, fmt.Errorf("invalid DATA %q: must be cpu-only, google, or alibaba", data)
	}
}

func validateOptions(opts options, ds datasetConfig) error {
	if opts.queryMode != "range" && opts.queryMode != "point" {
		return fmt.Errorf("invalid QUERY_MODE %q: must be range or point", opts.queryMode)
	}
	if opts.workers <= 0 {
		return fmt.Errorf("WORKERS must be > 0")
	}
	if opts.duration <= 0 {
		return fmt.Errorf("DURATION must be > 0")
	}
	if opts.queryMode == "range" && opts.windowHours <= 0 {
		return fmt.Errorf("WINDOW_HOURS must be > 0 when QUERY_MODE=range")
	}
	if opts.stepSeconds <= 0 {
		return fmt.Errorf("STEP_SECONDS must be > 0")
	}
	if opts.timeout <= 0 {
		return fmt.Errorf("timeout must be > 0")
	}
	if opts.fetchSize <= 0 {
		return fmt.Errorf("fetch_size must be > 0")
	}
	if opts.data == "cpu-only" && opts.maxHostID < 0 {
		return fmt.Errorf("max_host_id must be >= 0 for DATA=cpu-only")
	}
	if opts.googleMaxMachineBucket < opts.bucketMin {
		return fmt.Errorf("google_max_machine_bucket must be >= bucket_min")
	}
	if opts.alibabaMaxMachineBucket < opts.bucketMin {
		return fmt.Errorf("alibaba_max_machine_bucket must be >= bucket_min")
	}
	if ds.endNS <= ds.startNS {
		return fmt.Errorf("END_NS must be > START_NS")
	}
	if opts.queryMode == "range" {
		windowNS := opts.windowHours * 3600 * nsPerSecond
		if windowNS > ds.endNS-ds.startNS {
			return fmt.Errorf("WINDOW_NS (%d) must be <= END_NS - START_NS (%d)", windowNS, ds.endNS-ds.startNS)
		}
	}
	return nil
}

// The generator writes all hosts in the first interval. Keep the original tag
// order because the Cassandra partition key includes the complete LP tag set.
func loadCPUTags(path string, maxHostID int) (map[string]string, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("open cpu_lp: %w", err)
	}
	defer file.Close()

	tags := make(map[string]string)
	scanner := bufio.NewScanner(file)
	for i := 0; i <= maxHostID && scanner.Scan(); i++ {
		series, _, _ := strings.Cut(scanner.Text(), " ")
		fields, ok := strings.CutPrefix(series, "cpu,")
		if !ok {
			return nil, fmt.Errorf("expected cpu measurement at line %d", i+1)
		}
		for _, tag := range strings.Split(fields, ",") {
			if host, ok := strings.CutPrefix(tag, "hostname="); ok {
				tags[host] = fields
				break
			}
		}
	}
	return tags, scanner.Err()
}

func validateCPUTags(tags map[string]string, maxHostID int) error {
	if len(tags) == 0 {
		return fmt.Errorf("cpu_lp did not contain any tags")
	}
	missing := make([]string, 0)
	for id := 0; id <= maxHostID; id++ {
		host := fmt.Sprintf("host_%d", id)
		if _, ok := tags[host]; !ok {
			missing = append(missing, host)
			if len(missing) >= 10 {
				break
			}
		}
	}
	if len(missing) > 0 {
		return fmt.Errorf("cpu_lp is missing required hosts up to max_host_id=%d, examples: %s", maxHostID, strings.Join(missing, ", "))
	}
	return nil
}

func parseAddr(addr string) ([]string, int, error) {
	parts := strings.Split(addr, ",")
	hosts := make([]string, 0, len(parts))
	port := 0
	for _, part := range parts {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		host, portText, err := net.SplitHostPort(part)
		if err != nil {
			return nil, 0, fmt.Errorf("ADDR must be ip:port, got %q: %w", part, err)
		}
		parsedPort, err := strconv.Atoi(portText)
		if err != nil || parsedPort <= 0 || parsedPort > 65535 {
			return nil, 0, fmt.Errorf("invalid Cassandra port in ADDR %q", part)
		}
		if port == 0 {
			port = parsedPort
		} else if port != parsedPort {
			return nil, 0, fmt.Errorf("all ADDR hosts must use the same port")
		}
		hosts = append(hosts, host)
	}
	if len(hosts) == 0 {
		return nil, 0, fmt.Errorf("ADDR must contain at least one host")
	}
	return hosts, port, nil
}

func buildCQL(table string, ordered bool, ascending bool) string {
	cql := fmt.Sprintf(`SELECT timestamp_ns, value
FROM %s
WHERE series_id = ?
  AND timestamp_ns >= ?
  AND timestamp_ns <= ?`, table)

	if ordered && !ascending {
		cql += "\nORDER BY timestamp_ns DESC"
	}
	return cql
}

func runBenchmark(opts options, ds datasetConfig, cpuTags map[string]string, session *gocql.Session, consistency gocql.Consistency, cql string) {
	stopCtx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	runCtx, cancel := context.WithTimeout(stopCtx, opts.duration)
	defer cancel()

	stats := &benchmarkStats{latenciesNS: make([]int64, 0, 1024)}
	started := time.Now()

	var wg sync.WaitGroup
	wg.Add(opts.workers)
	for workerID := 0; workerID < opts.workers; workerID++ {
		seed := time.Now().UnixNano() + int64(workerID)*1_000_003
		rng := rand.New(rand.NewSource(seed))
		go func(id int, r *rand.Rand) {
			defer wg.Done()
			workerLoop(runCtx, opts, ds, cpuTags, session, consistency, cql, stats, r)
		}(workerID, rng)
	}

	wg.Wait()
	elapsed := time.Since(started)
	printSummary(opts, ds, stats, elapsed)
}

func workerLoop(ctx context.Context, opts options, ds datasetConfig, cpuTags map[string]string, session *gocql.Session, consistency gocql.Consistency, cql string, stats *benchmarkStats, rng *rand.Rand) {
	for {
		select {
		case <-ctx.Done():
			return
		default:
		}

		tags := randomTags(opts, cpuTags, rng)
		startNS, endNS := randomTimeRange(opts, ds, rng)

		started := time.Now()
		rows, err := executeLogicalQuery(opts, ds, tags, startNS, endNS, session, consistency, cql)
		latency := time.Since(started)
		if err != nil {
			stats.recordFailure(err)
			continue
		}
		stats.recordSuccess(rows, latency)
	}
}

func randomTags(opts options, cpuTags map[string]string, rng *rand.Rand) string {
	switch opts.data {
	case "cpu-only":
		hostID := rng.Intn(opts.maxHostID + 1)
		return cpuTags[fmt.Sprintf("host_%d", hostID)]
	case "google":
		bucket := opts.bucketMin + rng.Intn(opts.googleMaxMachineBucket-opts.bucketMin+1)
		return fmt.Sprintf("machine_bucket=%d", bucket)
	case "alibaba":
		bucket := opts.bucketMin + rng.Intn(opts.alibabaMaxMachineBucket-opts.bucketMin+1)
		return fmt.Sprintf("machine_bucket=%d", bucket)
	default:
		return ""
	}
}

func randomTimeRange(opts options, ds datasetConfig, rng *rand.Rand) (int64, int64) {
	stepNS := opts.stepSeconds * nsPerSecond
	if opts.queryMode == "point" {
		slotMax := (ds.endNS - ds.startNS - 1) / stepNS
		slot := randomInt64(rng, 0, slotMax)
		startNS := ds.startNS + slot*stepNS
		return startNS, startNS
	}

	windowNS := opts.windowHours * 3600 * nsPerSecond
	maxStartNS := ds.endNS - windowNS
	slotMax := (maxStartNS - ds.startNS) / stepNS
	slot := randomInt64(rng, 0, slotMax)
	startNS := ds.startNS + slot*stepNS
	return startNS, startNS + windowNS - 1 // CQL uses an inclusive upper bound.
}

func randomInt64(rng *rand.Rand, min int64, max int64) int64 {
	if max <= min {
		return min
	}
	return min + rng.Int63n(max-min+1)
}

func executeLogicalQuery(opts options, ds datasetConfig, tags string, startNS int64, endNS int64, session *gocql.Session, consistency gocql.Consistency, cql string) (int64, error) {
	ranges := splitDateRanges(startNS, endNS)
	var totalRows int64

	for _, dr := range ranges {
		queryCtx, cancel := context.WithTimeout(context.Background(), opts.timeout)
		rows, err := executeDateQuery(queryCtx, opts, ds, tags, dr, session, consistency, cql)
		cancel()
		if err != nil {
			return totalRows, err
		}
		totalRows += rows
	}
	return totalRows, nil
}

func executeDateQuery(ctx context.Context, opts options, ds datasetConfig, tags string, dr dateRange, session *gocql.Session, consistency gocql.Consistency, cql string) (int64, error) {
	seriesID := fmt.Sprintf("%s,%s#%s#%s", ds.measurement, tags, ds.field, dr.date)
	iter := session.Query(cql, seriesID, dr.startNS, dr.endNS).
		Consistency(consistency).
		PageSize(opts.fetchSize).
		WithContext(ctx).
		Iter()

	var rows int64
	if ds.valueType == "double" {
		var ts int64
		var value float64
		for iter.Scan(&ts, &value) {
			rows++
		}
	} else {
		var ts int64
		var value int64
		for iter.Scan(&ts, &value) {
			rows++
		}
	}

	if err := iter.Close(); err != nil {
		return rows, fmt.Errorf("query date=%s time=[%d,%d]: %w", dr.date, dr.startNS, dr.endNS, err)
	}
	return rows, nil
}

func splitDateRanges(startNS int64, endNS int64) []dateRange {
	startTime := time.Unix(0, startNS).UTC()
	endTime := time.Unix(0, endNS).UTC()

	startDay := utcMidnight(startTime)
	endDay := utcMidnight(endTime)

	var ranges []dateRange
	for day := startDay; !day.After(endDay); day = day.AddDate(0, 0, 1) {
		nextDay := day.AddDate(0, 0, 1)
		partitionStart := maxInt64(startNS, day.UnixNano())
		partitionEnd := minInt64(endNS, nextDay.UnixNano()-1)
		ranges = append(ranges, dateRange{
			date:    day.Format("2006-01-02"),
			startNS: partitionStart,
			endNS:   partitionEnd,
		})
	}
	return ranges
}

func utcMidnight(t time.Time) time.Time {
	y, m, d := t.UTC().Date()
	return time.Date(y, m, d, 0, 0, 0, 0, time.UTC)
}

func maxInt64(a int64, b int64) int64 {
	if a > b {
		return a
	}
	return b
}

func minInt64(a int64, b int64) int64 {
	if a < b {
		return a
	}
	return b
}

func (s *benchmarkStats) recordSuccess(rows int64, latency time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.success++
	s.rowsTotal += rows
	s.latenciesNS = append(s.latenciesNS, int64(latency))
}

func (s *benchmarkStats) recordFailure(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.failed++
	if len(s.errorSamples) < 20 {
		s.errorSamples = append(s.errorSamples, err.Error())
	}
}

func summarizeLatency(latencies []int64) latencySummary {
	if len(latencies) == 0 {
		return latencySummary{}
	}

	sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
	var sum float64
	for _, latency := range latencies {
		sum += float64(latency)
	}

	return latencySummary{
		count: len(latencies),
		avg:   nsToMs(sum / float64(len(latencies))),
		min:   nsToMs(float64(latencies[0])),
		med:   nsToMs(float64(nearestRank(latencies, 50))),
		p90:   nsToMs(float64(nearestRank(latencies, 90))),
		p95:   nsToMs(float64(nearestRank(latencies, 95))),
		p99:   nsToMs(float64(nearestRank(latencies, 99))),
		p999:  nsToMs(float64(nearestRank(latencies, 99.9))),
		p9999: nsToMs(float64(nearestRank(latencies, 99.99))),
		max:   nsToMs(float64(latencies[len(latencies)-1])),
	}
}

func nearestRank(sorted []int64, percentile float64) int64 {
	if len(sorted) == 0 {
		return 0
	}
	rank := int(math.Ceil(percentile/100*float64(len(sorted)))) - 1
	if rank < 0 {
		rank = 0
	}
	if rank >= len(sorted) {
		rank = len(sorted) - 1
	}
	return sorted[rank]
}

func nsToMs(ns float64) float64 {
	return ns / 1_000_000
}

func printSummary(opts options, ds datasetConfig, stats *benchmarkStats, elapsed time.Duration) {
	elapsedSec := elapsed.Seconds()
	if elapsedSec <= 0 {
		elapsedSec = 1e-9
	}
	queriesTotal := stats.success + stats.failed
	bytesEstimated := stats.rowsTotal * 16
	latency := summarizeLatency(stats.latenciesNS)

	fmt.Println("================ Cassandra Query Benchmark Summary ================")
	fmt.Printf("data=%s\n", opts.data)
	fmt.Printf("addr=%s\n", opts.addr)
	fmt.Printf("keyspace=%s\n", opts.keyspace)
	fmt.Printf("table=%s\n", ds.table)
	fmt.Printf("measurement=%s\n", ds.measurement)
	fmt.Printf("field=%s\n", ds.field)
	fmt.Printf("workers=%d\n", opts.workers)
	fmt.Printf("duration=%s\n", opts.duration)
	fmt.Printf("elapsed_sec=%.3f\n", elapsedSec)
	fmt.Printf("query_mode=%s\n", opts.queryMode)
	fmt.Printf("window_hours=%d\n", opts.windowHours)
	fmt.Printf("step_seconds=%d\n", opts.stepSeconds)
	fmt.Println()
	fmt.Printf("queries_total=%d\n", queriesTotal)
	fmt.Printf("queries_success=%d\n", stats.success)
	fmt.Printf("queries_failed=%d\n", stats.failed)
	fmt.Printf("rows_total=%d\n", stats.rowsTotal)
	fmt.Printf("bytes_received_total=%d\n", bytesEstimated)
	fmt.Printf("bytes_received_total_estimated=%d\n", bytesEstimated)
	fmt.Printf("bytes_received_estimation_method=%q\n", "rows_total * 16 bytes")
	fmt.Println()
	fmt.Printf("qps=%.3f\n", float64(stats.success)/elapsedSec)
	fmt.Printf("rows_per_sec=%.3f\n", float64(stats.rowsTotal)/elapsedSec)
	fmt.Printf("bytes_per_sec=%.3f\n", float64(bytesEstimated)/elapsedSec)
	fmt.Printf("mb_per_sec=%.3f\n", float64(bytesEstimated)/elapsedSec/1024/1024)
	fmt.Println()
	fmt.Println("latency_scope=success_only")
	if latency.count == 0 {
		fmt.Println("warning=no successful queries; latency metrics are NaN")
		fmt.Println("avg=NaN")
		fmt.Println("min=NaN")
		fmt.Println("med=NaN")
		fmt.Println("p(90)=NaN")
		fmt.Println("p(95)=NaN")
		fmt.Println("p(99)=NaN")
		fmt.Println("p(99.9)=NaN")
		fmt.Println("p(99.99)=NaN")
		fmt.Println("max=NaN")
		fmt.Println("query_latency=avg=NaN min=NaN med=NaN p(90)=NaN p(95)=NaN p(99)=NaN p(99.9)=NaN p(99.99)=NaN max=NaN")
	} else {
		fmt.Printf("avg=%.3fms\n", latency.avg)
		fmt.Printf("min=%.3fms\n", latency.min)
		fmt.Printf("med=%.3fms\n", latency.med)
		fmt.Printf("p(90)=%.3fms\n", latency.p90)
		fmt.Printf("p(95)=%.3fms\n", latency.p95)
		fmt.Printf("p(99)=%.3fms\n", latency.p99)
		fmt.Printf("p(99.9)=%.3fms\n", latency.p999)
		fmt.Printf("p(99.99)=%.3fms\n", latency.p9999)
		fmt.Printf("max=%.3fms\n", latency.max)
		fmt.Printf("query_latency=avg=%.3fms min=%.3fms med=%.3fms p(90)=%.3fms p(95)=%.3fms p(99)=%.3fms p(99.9)=%.3fms p(99.99)=%.3fms max=%.3fms\n",
			latency.avg, latency.min, latency.med, latency.p90, latency.p95, latency.p99, latency.p999, latency.p9999, latency.max)
	}

	if len(stats.errorSamples) > 0 {
		fmt.Println()
		fmt.Println("error_samples:")
		for i, sample := range stats.errorSamples {
			fmt.Printf("[%d] %s\n", i+1, sample)
		}
	}
	fmt.Println("=================================================================")
}

func exitWithError(err error) {
	fmt.Fprintf(os.Stderr, "error: %v\n", err)
	os.Exit(1)
}
