package queryclient

// DB-1 to DB-4, DB-9, DB-10, DB-15 and DB-16 (manifest.database): the database of a
// query, management, read-only or streaming call.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"go.edelbyte.io/sdk/auth"
)

const (
	noDatabaseText = "no database: every call names one"
	kindIngest     = "ingest"
	testEndpoint   = "http://localhost:8080"
)

type dbCase struct {
	Name            string  `json:"name"`
	Kind            string  `json:"kind"`
	Csl             string  `json:"csl"`
	DefaultDatabase *string `json:"defaultDatabase"`
	Database        *string `json:"database"`
	Expect          struct {
		Db      string `json:"db"`
		Refused bool   `json:"refused"`
	} `json:"expect"`
}

func loadDBCases(t *testing.T) []dbCase {
	t.Helper()
	dir := findConformanceDir(t)
	var m struct {
		Database struct {
			Fixtures struct {
				Calls string `json:"calls"`
			} `json:"fixtures"`
		} `json:"database"`
	}
	if err := json.Unmarshal(loadFixture(t, dir, "manifest.json"), &m); err != nil {
		t.Fatal(err)
	}
	var fx struct {
		Cases []dbCase `json:"cases"`
	}
	if err := json.Unmarshal(loadFixture(t, dir, m.Database.Fixtures.Calls), &fx); err != nil {
		t.Fatal(err)
	}
	return fx.Cases
}

func dbClient(t *testing.T, rt http.RoundTripper, provider auth.TokenProvider) *V2QueryClient {
	t.Helper()
	c, err := New(testEndpoint, WithHTTPClient(&http.Client{Transport: rt}), WithTokenProvider(provider))
	if err != nil {
		t.Fatal(err)
	}
	return c
}

// callOf runs one call of the fixture's kind, naming db when it is not nil.
func callOf(c *V2QueryClient, kind, csl string, db *string) error {
	database := ""
	if db != nil {
		database = *db
	}
	ctx := context.Background()
	switch kind {
	case "query":
		_, err := c.ExecuteQuery(ctx, database, csl, nil)
		return err
	case "command":
		_, err := c.ExecuteMgmt(ctx, database, csl, nil)
		return err
	case "readOnlyQuery", "readOnlyCommand":
		_, err := c.ExecuteReadOnly(ctx, database, csl, nil)
		return err
	case "streaming":
		res, err := c.ExecuteQueryStreaming(ctx, database, csl, nil)
		if err != nil {
			return err
		}
		return res.Close()
	}
	return fmt.Errorf("unknown call kind %q", kind)
}

func assertRefused(t *testing.T, err error) {
	t.Helper()
	var qe *QueryError
	if !errors.As(err, &qe) || qe.Origin() != OriginClient || !qe.Permanent() || qe.StatusCode != 0 ||
		!strings.Contains(qe.Message, noDatabaseText) {
		t.Fatalf("err = %v, want a permanent client-origin *QueryError with %q", err, noDatabaseText)
	}
}

func TestDB1To4And16_EachCallSendsItsDatabaseOrIsRefused(t *testing.T) {
	for _, tc := range loadDBCases(t) {
		if tc.Kind == kindIngest {
			continue
		}
		t.Run(tc.Name, func(t *testing.T) {
			// A client has no default database, so a case that falls back to one has no call to make.
			if tc.DefaultDatabase != nil && (tc.Database == nil || strings.TrimSpace(*tc.Database) == "") {
				t.Skip("a client has no default database")
			}
			var tokens atomic.Int32
			rt := newReadOnlyTransport(t)
			c := dbClient(t, rt, countingTokenProvider(&tokens))

			err := callOf(c, tc.Kind, tc.Csl, tc.Database)

			if tc.Expect.Refused {
				assertRefused(t, err)
				if len(rt.requests) != 0 || tokens.Load() != 0 {
					t.Fatalf("%d requests and %d token calls, want none", len(rt.requests), tokens.Load())
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if len(rt.requests) != 1 {
				t.Fatalf("%d requests, want 1", len(rt.requests))
			}
			if got := decodeSentBody(t, rt.requests[0]).Db; got != tc.Expect.Db || got == "" {
				t.Fatalf("db = %q, want %q", got, tc.Expect.Db)
			}
		})
	}
}

func TestDB9_ConcurrentCallsNeverCrossDatabases(t *testing.T) {
	const calls, databases = 300, 100
	var tokens atomic.Int32
	rt := newReadOnlyTransport(t)
	provider := auth.NewDefaultTokenManager(countingTokenProvider(&tokens), auth.NewInMemoryTokenCache())
	c := dbClient(t, rt, provider)

	var wg sync.WaitGroup
	errs := make(chan error, calls)
	for i := range calls {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := c.ExecuteQuery(context.Background(), fmt.Sprintf("db%d", i%databases), fmt.Sprintf("print %d", i), nil)
			errs <- err
		}()
	}
	wg.Wait()
	close(errs)

	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	if len(rt.requests) != calls {
		t.Fatalf("%d requests, want %d", len(rt.requests), calls)
	}
	for _, r := range rt.requests {
		b := decodeSentBody(t, r)
		var i int
		if _, err := fmt.Sscanf(b.Csl, "print %d", &i); err != nil || b.Db != fmt.Sprintf("db%d", i%databases) {
			t.Fatalf("%q was sent to %q", b.Csl, b.Db)
		}
	}
	if tokens.Load() != 1 {
		t.Fatalf("%d token calls, want 1", tokens.Load())
	}
}

func TestDB15_ADatabaseThatDoesNotExistIsSentAsGiven(t *testing.T) {
	rt := newReadOnlyTransport(t)
	c := dbClient(t, rt, auth.NoOp)
	commands := []string{".create database X", ".create table T (x:int)", ".show databases"}

	for _, cmd := range commands {
		if _, err := c.ExecuteMgmt(context.Background(), "X", cmd, nil); err != nil {
			t.Fatal(err)
		}
	}

	if len(rt.requests) != len(commands) {
		t.Fatalf("%d requests, want %d", len(rt.requests), len(commands))
	}
	for i, r := range rt.requests {
		if b := decodeSentBody(t, r); b.Db != "X" || b.Csl != commands[i] {
			t.Errorf("request %d = %q on %q", i, b.Csl, b.Db)
		}
	}
}
