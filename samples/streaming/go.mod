module go.edelbyte.io/sdk/samples/streaming

go 1.26.0

require go.edelbyte.io/sdk v0.20.0

require github.com/google/uuid v1.6.0 // indirect

require golang.org/x/oauth2 v0.38.0 // indirect

// Inside this repository the sample builds against the SDK sources next to it. In your own
// project, leave this line out and add the SDK with go get.
replace go.edelbyte.io/sdk => ../..
