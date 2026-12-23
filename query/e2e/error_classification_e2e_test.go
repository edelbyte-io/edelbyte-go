package e2e

import (
	"context"
	"errors"
	"testing"

	"go.edelbyte.io/sdk/queryclient"
)

// The missing-table probes against a live cluster: every failure says whether to try again, with the
// status of the answer that carried it and the engine's code when it sent one.

func wantFailure(t *testing.T, err error, permanent bool, status int, code string) queryclient.Error {
	t.Helper()
	var f queryclient.Error
	if !errors.As(err, &f) {
		t.Fatalf("err = %v (%T), want a queryclient.Error", err, err)
	}
	if f.Permanent() != permanent || f.HTTPStatus() != status || f.ErrorCode() != code ||
		f.Origin() != queryclient.OriginService || f.ClientRequestID() == "" {
		t.Errorf("permanent=%v status=%d code=%q origin=%s id=%q, want permanent=%v status=%d code=%q origin=service and an id: %v",
			f.Permanent(), f.HTTPStatus(), f.ErrorCode(), f.Origin(), f.ClientRequestID(), permanent, status, code, err)
	}
	return f
}

func TestErrorClassification_QueryMissingTable(t *testing.T) {
	qc := newQueryClient(t)
	_, err := qc.ExecuteQuery(context.Background(), testDB(), "NoSuchTable_probe | take 1", nil)
	wantFailure(t, err, true, 400, "")
}

func TestErrorClassification_ManagementMissingTable(t *testing.T) {
	qc := newQueryClient(t)
	_, err := qc.ExecuteMgmt(context.Background(), testDB(), ".show table NoSuchTable_probe schema as json", nil)
	wantFailure(t, err, true, 200, "")
}

func TestErrorClassification_IngestIntoMissingTable(t *testing.T) {
	qc := newQueryClient(t)
	_, err := qc.ExecuteMgmt(context.Background(), testDB(),
		`.ingest into table NoSuchTable_probe ("https://example.invalid/part-0001.json.gz")`, nil)
	var ice *queryclient.IngestCommandError
	if !errors.As(err, &ice) {
		t.Fatalf("err = %v (%T), want *queryclient.IngestCommandError", err, err)
	}
	wantFailure(t, err, true, 200, "NotFound")
}
