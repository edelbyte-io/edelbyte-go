module go.edelbyte.io/sdk/query/e2e

go 1.26.0

require (
	github.com/google/uuid v1.6.0
	go.edelbyte.io/sdk v0.20.0
)

require golang.org/x/oauth2 v0.38.0 // indirect

// The SDK module builds from this repository. Consumers ignore replace directives and resolve
// the version required above.
replace go.edelbyte.io/sdk => ../..
