// Package ingestclient sends data to an Edelbyte cluster and reports what became of it.
//
// NewDirectIngestClient returns a *DirectIngestClient, which implements IngestClient; accept the interface to take
// any client or a fake. One client serves every database of a cluster: an ingest names its database and table.
// Sources come from go.edelbyte.io/sdk/ingest/source.
//
//	ic, err := ingestclient.NewDirectIngestClient(clusterURL, ingestclient.WithToken(token))
//	if err != nil {
//		return err
//	}
//	defer ic.Close()
//
//	res, err := ic.IngestStream(ctx, database, "MyTable",
//		source.NewStreamSource(reader, source.IngestionFormatJSON, source.SourceOptions{}),
//		ingestclient.IngestOptions{})
//
// Call IngestStream or IngestFile once per source: one request, one outcome. The server batches. A result is
// completed (committed) or queued (stored for later ingestion or, with IngestOptions.AckBeforePublication, committed
// but maybe not visible yet); a queued result is final, and sending it again ingests the data twice.
// The client gzips a payload unless it is Avro or already declared compressed.
//
// IngestOptions.Tag and IngestOptions.Tracking choose which outcomes get a row in the cluster's ingestion status.
// QueryIngestionStatus reads those rows for an IngestionStatusFilter (ids, a tag, a start time), and
// WaitForIngestionStatus waits on a list of filters until each has settled; StatusFiltersOf builds them from results.
//
// A failed call returns an error that implements Error; an ingest the server answered is an *IngestError. The
// client sends an ingest again only on a 429; see WithRetryPolicy.
package ingestclient
