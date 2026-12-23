// Package doccheck type-checks the Go snippets of the documentation against the SDK's own sources, so a
// renamed type, a removed method or a stale import path in a README fails the build.
package doccheck

import (
	"fmt"
	"go/ast"
	"go/importer"
	"go/parser"
	"go/token"
	"go/types"
	"os"
	"regexp"
	"strings"
	"testing"
)

var docs = []string{
	"../../README.md", "../../TROUBLESHOOTING.md", "../../samples/README.md",
	"../../docs/query.md", "../../docs/ingest.md", "../../docs/authentication.md", "../../docs/errors.md",
	"../../docs/transport.md",
}

// The package comments on pkg.go.dev. The code blocks of one comment are checked together, as one snippet.
var packageDocs = []string{"../../queryclient/doc.go", "../../ingestclient/doc.go"}

// A snippet that names one of these needs a module the SDK does not depend on, or is an outline.
var thirdParty = []string{"backoff.", "retry.", "myTokenLib", "azidentity.", "// go get "}

const imports = `
import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"log/slog"
	"net/http"
	"os"
	"sync"
	"time"

	"github.com/google/uuid"

	"go.edelbyte.io/sdk/api/trustedendpoints"
	"go.edelbyte.io/sdk/auth"
	"go.edelbyte.io/sdk/ingestclient"
	"go.edelbyte.io/sdk/ingest/source"
	"go.edelbyte.io/sdk/queryclient"
)
`

// What the snippets take as given, by name. A name the snippet defines itself with := is left out, so
// `qc, err := ...` still has a new variable on its left.
var given = []struct{ name, typ string }{
	{"ctx", "context.Context"},
	{"err", "error"},
	{"url, clusterURL, token, database, csl, traceID, tenantID", "string"},
	{"issuerURL, clientID, clientSecret, accessKeyID, secretAccessKey, sessionToken", "string"},
	{"pemBytes", "[]byte"},
	{"reader", "io.Reader"},
	{"src", "source.IngestionSource"},
	{"paths", "[]string"},
	{"sources", "[]source.IngestionSource"},
	{"logger", "*slog.Logger"},
	{"provider, myProvider", "auth.TokenProvider"},
	{"cache", "auth.TokenCache"},
	{"qc", "*queryclient.V2QueryClient"},
	{"ic", "*ingestclient.DirectIngestClient"},
	{"meta", "*auth.ProtectedResourceMetadata"},
}

func declarations(snippet string) string {
	var b strings.Builder
	for _, g := range given {
		var names []string
		for _, n := range strings.Split(g.name, ", ") {
			define := regexp.MustCompile(`(?m)^\s*(?:\w+,\s*)*` + n + `(?:,\s*\w+)*\s*:=`)
			if !define.MatchString(snippet) {
				names = append(names, n)
			}
		}
		if len(names) > 0 {
			fmt.Fprintf(&b, "\tvar %s %s\n", strings.Join(names, ", "), g.typ)
		}
	}
	return b.String()
}

var importBlock = regexp.MustCompile(`(?s)^import \(.*?\)\n`)

var fence = regexp.MustCompile("(?s)```go\n(.*?)\n\\s*```")

// A line of a code block in a package comment.
var commentCode = regexp.MustCompile(`(?m)^//\t(.*)$`)

func TestDocSnippetsCompile(t *testing.T) {
	checked := 0
	for _, doc := range docs {
		raw, err := os.ReadFile(doc)
		if err != nil {
			t.Fatal(err)
		}
		for i, m := range fence.FindAllStringSubmatch(string(raw), -1) {
			snippet := m[1]
			if skipped(snippet) {
				continue
			}
			checked++
			t.Run(fmt.Sprintf("%s#%d", doc, i+1), func(t *testing.T) { check(t, snippet) })
		}
	}
	if checked == 0 {
		t.Fatal("no Go snippet found: the docs moved?")
	}
}

func TestPackageDocSnippetsCompile(t *testing.T) {
	for _, doc := range packageDocs {
		t.Run(doc, func(t *testing.T) {
			raw, err := os.ReadFile(doc)
			if err != nil {
				t.Fatal(err)
			}
			var lines []string
			for _, m := range commentCode.FindAllStringSubmatch(string(raw), -1) {
				lines = append(lines, m[1])
			}
			if len(lines) == 0 {
				t.Fatal("no code block found: the package comment moved?")
			}
			check(t, strings.Join(lines, "\n"))
		})
	}
}

func skipped(snippet string) bool {
	for _, s := range thirdParty {
		if strings.Contains(snippet, s) {
			return true
		}
	}
	return false
}

var (
	fset = token.NewFileSet()
	imp  = importer.ForCompiler(fset, "source", nil) // reads each package once for all snippets
)

func check(t *testing.T, snippet string) {
	snippet = importBlock.ReplaceAllString(snippet, "") // the prelude imports the same
	src := "package p\n" + imports
	first, _, _ := strings.Cut(strings.TrimSpace(snippet), " ")
	if first == "type" || first == "func" {
		src += snippet + "\n"
	} else {
		src += "func _() error {\n" + declarations(snippet) + snippet + "\n\treturn nil\n}\n"
	}
	file, err := parser.ParseFile(fset, "snippet.go", src, parser.SkipObjectResolution)
	if err != nil {
		t.Fatalf("%v\n%s", err, snippet)
	}
	conf := types.Config{
		Importer: imp,
		Error: func(err error) {
			// A snippet shows a call, not that its results are used.
			if msg := err.Error(); !strings.Contains(msg, "declared and not used") &&
				!strings.Contains(msg, "and not used") && !strings.Contains(msg, "is not used") {
				t.Error(err)
			}
		},
	}
	_, _ = conf.Check("p", fset, []*ast.File{file}, nil)
}
