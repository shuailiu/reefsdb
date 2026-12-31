package main

import (
	"bufio"
	"flag"
	"fmt"
	"math"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/gocql/gocql"
)

// The archived TSBS loader closes its session before the first batch.
// Use the same schema and logged batches, reading the benchmark LP directly.
func runLoader(args []string) error {
	flags := flag.NewFlagSet("load", flag.ContinueOnError)
	path := flags.String("file", "", "FGCL line protocol input")
	limit := flags.Uint64("limit", 0, "LP lines to ingest (0 for all)")
	addr := flags.String("hosts", "127.0.0.1:9042", "Cassandra endpoints")
	keyspace := flags.String("db-name", "tsbs_flush", "Existing keyspace")
	workers := flags.Int("workers", 32, "Concurrent batch writers")
	timeout := flags.Duration("write-timeout", 10*time.Second, "Batch timeout")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if *workers < 1 || *timeout <= 0 {
		return fmt.Errorf("workers and write-timeout must be positive")
	}
	input, err := os.Open(*path)
	if err != nil {
		return err
	}
	defer input.Close()
	hosts, port, err := parseAddr(*addr)
	if err != nil {
		return err
	}
	cluster := gocql.NewCluster(hosts...)
	cluster.Port, cluster.Keyspace = port, *keyspace
	cluster.Timeout, cluster.Consistency = *timeout, gocql.One
	session, err := cluster.CreateSession()
	if err != nil {
		return err
	}
	defer session.Close()

	start := time.Now()
	batches := make(chan *gocql.Batch, *workers)
	failure := make(chan error, 1)
	var wg sync.WaitGroup
	for i := 0; i < *workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for batch := range batches {
				if err := session.ExecuteBatch(batch); err != nil {
					select {
					case failure <- err:
					default:
					}
					return
				}
			}
		}()
	}
	send := func(batch *gocql.Batch) error {
		select {
		case batches <- batch:
			return nil
		case err := <-failure:
			return err
		}
	}
	rows, points, err := loadLP(bufio.NewScanner(input), *limit, session, send)
	close(batches)
	wg.Wait()
	if err != nil {
		return err
	}
	select {
	case err := <-failure:
		return err
	default:
	}
	elapsed := time.Since(start).Seconds()
	fmt.Printf("loaded %d metrics in %.3fsec with %d workers (mean rate %.2f metrics/sec)\n", points, elapsed, *workers, float64(points)/elapsed)
	fmt.Printf("lp_lines=%d field_points=%d\n", rows, points)
	return nil
}

// Each numeric field becomes a CQL row. Preserve LP tag order and partition by UTC date.
func loadLP(scanner *bufio.Scanner, limit uint64, session *gocql.Session, send func(*gocql.Batch) error) (uint64, uint64, error) {
	var rows, points uint64
	var day int64 = -1
	var date string
	batch := session.NewBatch(gocql.LoggedBatch)
	for (limit == 0 || rows < limit) && scanner.Scan() {
		rows++
		series, rest, _ := strings.Cut(scanner.Text(), " ")
		fields, timestamp, ok := strings.Cut(rest, " ")
		ns, err := strconv.ParseInt(timestamp, 10, 64)
		if !ok || err != nil || ns < 0 {
			return rows, points, fmt.Errorf("invalid LP timestamp on line %d", rows)
		}
		if d := ns / (86400 * nsPerSecond); d != day {
			day = d
			date = time.Unix(0, ns).UTC().Format("2006-01-02")
		}
		for _, pair := range strings.Split(fields, ",") {
			key, text, ok := strings.Cut(pair, "=")
			if !ok || key == "" {
				return rows, points, fmt.Errorf("invalid LP field on line %d", rows)
			}
			id := series + "#" + key + "#" + date
			if integer, ok := strings.CutSuffix(text, "i"); ok {
				n, err := strconv.ParseInt(integer, 10, 64)
				if err != nil {
					return rows, points, fmt.Errorf("line %d: %w", rows, err)
				}
				batch.Query("INSERT INTO series_bigint (series_id, timestamp_ns, value) VALUES (?, ?, ?)", id, ns, n)
			} else {
				n, err := strconv.ParseFloat(text, 64)
				if err != nil || math.IsInf(n, 0) || math.IsNaN(n) {
					return rows, points, fmt.Errorf("invalid float on line %d", rows)
				}
				batch.Query("INSERT INTO series_double (series_id, timestamp_ns, value) VALUES (?, ?, ?)", id, ns, n)
			}
			points++
			if len(batch.Entries) == 100 {
				if err := send(batch); err != nil {
					return rows, points, err
				}
				batch = session.NewBatch(gocql.LoggedBatch)
			}
		}
	}
	if err := scanner.Err(); err != nil {
		return rows, points, err
	}
	if limit > 0 && rows < limit {
		return rows, points, fmt.Errorf("input ended after %d LP lines, requested %d", rows, limit)
	}
	if len(batch.Entries) > 0 {
		return rows, points, send(batch)
	}
	return rows, points, nil
}
