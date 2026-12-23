// Package queryclient runs KQL queries and management commands against an Edelbyte cluster.
//
// New returns a *V2QueryClient, which implements QueryClient; accept the interface to take any client or a fake.
// One client serves every database of a cluster: every call names its database, and the client has no default.
//
//	qc, err := queryclient.New(clusterURL,
//		queryclient.WithToken(token),
//	)
//	if err != nil {
//		return err
//	}
//	defer qc.Close()
//
//	res, err := qc.ExecuteQuery(ctx, database, "MyTable | take 10", nil)
//
// ExecuteQuery buffers the result as a QueryResult of tables and rows. ExecuteQueryStreaming returns the rows as they
// arrive, so memory does not grow with the result. ExecuteMgmt runs a management command. ExecuteReadOnly sends
// user-written text to one or the other (see IsManagementCommand) and marks it read-only, so the cluster refuses
// anything that would change state.
//
// WithToken sends a token you already hold. WithTokenProvider takes any auth.TokenProvider, for a credential the SDK
// should use to acquire and refresh tokens.
//
// A failed call returns an error that implements Error: Permanent, HTTPStatus, ErrorCode, Origin and ClientRequestID
// say whether sending the same request again can succeed. A non-2xx answer is a *QueryError. The client
// sends a refused call again when that is safe; see WithRetryPolicy.
package queryclient
