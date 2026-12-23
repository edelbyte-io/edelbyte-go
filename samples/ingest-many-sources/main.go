// Command ingest-many-sources sends many small sources to one table two ways and prints how long each took:
//
//  1. one after another: every call waits for the server's batch window;
//  2. several at once, with a cap: the server puts the requests that arrive together in one batch.
//
// The SDK keeps no queue and does not batch. The engine batches direct ingest per (database, table, options), so
// sending concurrently is what makes the difference. Requires a running Edelbyte cluster, see samples/README.md.
//
// Usage: go run . [sources=24] [inFlight=8]
package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"strconv"
	"sync"
	"time"

	"github.com/google/uuid"

	"go.edelbyte.io/sdk/ingest/source"
	"go.edelbyte.io/sdk/ingestclient"
	"go.edelbyte.io/sdk/queryclient"
)

const rowsPerSource = 200

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

// run holds the work so that its deferred cleanup (drop the table, close the clients) runs before main exits.
func run() error {
	clusterURL, err := requireEnv("EDELBYTE_CLUSTER_URL")
	if err != nil {
		return err
	}
	token := os.Getenv("EDELBYTE_TOKEN")
	database := envOrDefault("EDELBYTE_DATABASE", "quickstart")
	sources, err := intArg(1, 24)
	if err != nil {
		return err
	}
	inFlight, err := intArg(2, 8)
	if err != nil {
		return err
	}
	table := "ManySourcesSample_" + uuid.NewString()[:8]

	ctx := context.Background()

	queryOpts := []queryclient.ClientOption{}
	var ingestOpts []ingestclient.ClientOption
	if token != "" {
		queryOpts = append(queryOpts, queryclient.WithToken(token))
		ingestOpts = append(ingestOpts, ingestclient.WithToken(token))
	}

	qc, err := queryclient.New(clusterURL, queryOpts...)
	if err != nil {
		return fmt.Errorf("query client: %w", err)
	}
	defer qc.Close()

	ic, err := ingestclient.NewDirectIngestClient(clusterURL, ingestOpts...)
	if err != nil {
		return fmt.Errorf("ingest client: %w", err)
	}
	defer ic.Close()

	if _, err := qc.ExecuteMgmt(ctx, database, fmt.Sprintf(".create table %s (Run: string, Seq: long, Val: long)", table), nil); err != nil {
		return fmt.Errorf("create table: %w", err)
	}
	defer func() {
		if _, err := qc.ExecuteMgmt(ctx, database, fmt.Sprintf(".drop table %s", table), nil); err != nil {
			log.Printf("drop table: %v", err)
		}
	}()

	// A fresh reader each time: a call reads its reader once. Each source gets a random source id,
	// which names it in the error and the SDK's log lines.
	send := func(run string, seq int) error {
		var csv bytes.Buffer
		for row := 0; row < rowsPerSource; row++ {
			fmt.Fprintf(&csv, "%s,%d,%d\n", run, seq, row)
		}
		src := source.NewStreamSource(&csv, source.IngestionFormatCSV, source.SourceOptions{})
		_, err := ic.IngestStream(ctx, database, table, src, ingestclient.IngestOptions{})
		return err
	}

	// 1. One at a time. Each call returns once the server has accepted the data.
	start := time.Now()
	for i := 0; i < sources; i++ {
		if err := send("sequential", i); err != nil {
			return fmt.Errorf("source %d: %w", i, err)
		}
	}
	fmt.Printf("%-14s %d sources in %.1f s\n", "one at a time", sources, time.Since(start).Seconds())

	// 2. Several at once. A buffered channel caps how many requests (and how many request bodies, which are built in
	//    memory) are in flight. Each call has its own outcome, so one failed source does not stop the others.
	permits := make(chan struct{}, inFlight)
	failures := make([]error, sources)
	var wg sync.WaitGroup
	start = time.Now()
	for i := 0; i < sources; i++ {
		wg.Add(1)
		permits <- struct{}{}
		go func(i int) {
			defer wg.Done()
			defer func() { <-permits }()
			failures[i] = send("concurrent", i)
		}(i)
	}
	wg.Wait()
	fmt.Printf("%-14s %d sources in %.1f s\n", fmt.Sprintf("%d in flight", inFlight), sources, time.Since(start).Seconds())

	failed := 0
	for i, err := range failures {
		if err == nil {
			continue
		}
		failed++
		// An *IngestError carries the source id, the status and the cause; the source can be built
		// and sent again.
		var ie *ingestclient.IngestError
		if errors.As(err, &ie) {
			fmt.Fprintf(os.Stderr, "source %s failed (status %d, permanent %v): %v\n", ie.SourceID, ie.StatusCode, ie.Permanent(), err)
		} else {
			fmt.Fprintf(os.Stderr, "source %d failed: %v\n", i, err)
		}
	}
	if failed > 0 {
		return fmt.Errorf("%d of %d concurrent sources failed", failed, sources)
	}
	return nil
}

func intArg(position, def int) (int, error) {
	if len(os.Args) <= position {
		return def, nil
	}
	n, err := strconv.Atoi(os.Args[position])
	if err != nil || n < 1 {
		return 0, fmt.Errorf("argument %d must be a positive number", position)
	}
	return n, nil
}

func requireEnv(name string) (string, error) {
	v := os.Getenv(name)
	if v == "" {
		return "", fmt.Errorf("%s must be set", name)
	}
	return v, nil
}

func envOrDefault(name, def string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return def
}
