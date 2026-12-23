// Command streaming reads a query as a stream, table by table and row by row, without holding the result in memory.
// It shows:
//
//  1. NextTable and NextRow, which pull from the response as the caller asks;
//  2. reading each table to its end: that read returns an error when the engine cut the result short (for example
//     at its 500,000-record limit), after the rows that did arrive;
//  3. closing the result.
//
// Requires a running Edelbyte cluster, see samples/README.md. Without a query it reads "range i from 1 to 10 step 1";
// try "range i from 1 to 3000000 step 1" to see a cut result.
//
// Usage: go run . [query]
package main

import (
	"context"
	"fmt"
	"log"
	"os"

	"go.edelbyte.io/sdk/queryclient"
)

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	clusterURL := os.Getenv("EDELBYTE_CLUSTER_URL")
	if clusterURL == "" {
		return fmt.Errorf("EDELBYTE_CLUSTER_URL must be set")
	}
	database := os.Getenv("EDELBYTE_DATABASE")
	if database == "" {
		database = "quickstart"
	}
	query := "range i from 1 to 10 step 1"
	if len(os.Args) > 1 {
		query = os.Args[1]
	}

	var opts []queryclient.ClientOption
	if token := os.Getenv("EDELBYTE_TOKEN"); token != "" { // omit for unauthenticated clusters
		opts = append(opts, queryclient.WithToken(token))
	}
	qc, err := queryclient.New(clusterURL, opts...)
	if err != nil {
		return fmt.Errorf("query client: %w", err)
	}
	defer qc.Close()

	ctx := context.Background()
	result, err := qc.ExecuteQueryStreaming(ctx, database, query, nil)
	if err != nil {
		return fmt.Errorf("query: %w", err)
	}
	defer result.Close() // aborts the transfer if it is still open

	var cut error
	for {
		table, ok, err := result.NextTable()
		if err != nil {
			return fmt.Errorf("next table: %w", err)
		}
		if !ok {
			break
		}
		if err := readTable(table); err != nil && cut == nil {
			cut = err
		}
	}
	if cut != nil {
		// The rows that arrived were printed above, but the result is not complete: do not report success.
		return fmt.Errorf("the result is incomplete: %w", cut)
	}
	fmt.Println("done")
	return nil
}

// readTable reads one table to its end. A result the engine cut short returns its error from the read of the end of
// the rows; the rows read before it are valid, and the error is returned so the caller can tell the result is
// incomplete.
func readTable(table *queryclient.StreamingTable) error {
	columns := table.ColumnNames()
	rows := 0
	for {
		row, ok, err := table.NextRow()
		if err != nil {
			fmt.Printf("%s: %d rows, then it failed: %v\n", table.TableName(), rows, err)
			return err
		}
		if !ok {
			break
		}
		if rows < 3 { // the first rows only: a table can hold millions
			value, _ := row.GetObject(columns[0])
			fmt.Printf("  %s %v\n", table.TableName(), value)
		}
		rows++
	}
	fmt.Printf("%s: %d rows\n", table.TableName(), rows)
	return nil
}
