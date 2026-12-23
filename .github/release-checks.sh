#!/bin/sh
# The checks a release of the Go SDK module must pass. A tag in the public repo is the release, and
# the Go module proxy keeps the first copy of every version for good, so the release preparation
# runs this on the exported tree before any tag exists. The release workflow runs it again on the
# tagged commit.
#
# Usage: sh .github/release-checks.sh <out dir> [<commit>]
#
# The version is the newest version in CHANGELOG.md. With a commit, the version's tag (vX.Y.Z, the
# tag of the module at the public repo's root) must be the only tag on it, and the module zip is
# built from it; without one, from the working tree. <out dir> receives the zip in the layout of a
# GOPROXY=file:// directory and its go.sum lines. Stops at the first failing check.
set -eu

out=${1:?usage: release-checks.sh <out dir> [<commit>]}
commit=${2:-}

# The SDK module, at the root, tagged v<version> on every release commit.
tagged=.
# Modules nested in it that are never tagged: the e2e tests and the sample programs. They require
# the SDK module and build against this tree with a replace directive.
untagged="auth/e2e query/e2e ingest/e2e samples/quickstart samples/ingest-many-sources samples/streaming"
# The shared conformance suite, test data only: a module of its own that requires nothing, so it
# stays out of the module zip. It is checked when this tree has it.
data=conformance
prefix=go.edelbyte.io/sdk
# .golangci.yml is schema v2, which a v1 binary cannot read. Keep in step with ci.yml.
lint_version=v2.12.2
# The modules check on the Go that runs this script, the go line of go.mod, and so is golangci-lint
# built. .github/modzip (golang.org/x/mod) needs a newer Go to build, so only that build uses this
# toolchain, which Go downloads. Raise it when a pin needs a newer one.
tools_toolchain=go1.26.0
export GOTOOLCHAIN=local

root=$(pwd)
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT

fail() {
    echo "::error::$*"
    exit 1
}

section() {
    echo
    echo "== $*"
}

version=v$(sed -n -E 's/^## \[([0-9][^]]*)\].*/\1/p' CHANGELOG.md | head -1)
[ "$version" != v ] || fail "CHANGELOG.md has no version heading"
echo "$version" | grep -qE '^v(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)(-[0-9A-Za-z.-]+)?$' ||
    fail "$version from CHANGELOG.md is not a module version vMAJOR.MINOR.PATCH"
echo "Version $version"

# Exactly the version's tag points at the commit. A push to main without them is
# not a release.
if [ -n "$commit" ]; then
    section "Tags at $commit"
    { [ "$(git rev-parse HEAD)" = "$(git rev-parse "$commit^{commit}")" ] && [ -z "$(git status --porcelain)" ]; } ||
        fail "The working tree is not a clean checkout of $commit"
    git tag --points-at "$commit" | LC_ALL=C sort >"$tmp/tags"
    sed 's/^/  /' "$tmp/tags"
    echo "$version" >"$tmp/expected"
    [ -s "$tmp/tags" ] ||
        fail "No release tag points at $commit. Every push to main must be a release commit with the tag $version"

    bad=0
    comm -23 "$tmp/expected" "$tmp/tags" >"$tmp/missing"
    comm -13 "$tmp/expected" "$tmp/tags" >"$tmp/unexpected"
    while read -r tag; do
        if other=$(git rev-parse -q --verify "refs/tags/$tag^{commit}"); then
            echo "::error::$tag points at $other, not at $commit"
        else
            echo "::error::$tag is missing"
        fi
        bad=1
    done <"$tmp/missing"
    while read -r tag; do
        echo "::error::$tag is not a tag of release $version"
        bad=1
    done <"$tmp/unexpected"
    [ "$bad" = 0 ] || exit 1
fi

# Every go.mod belongs to a module listed above, and the SDK module has the path its tag needs.
section "Modules"
find . -name go.mod ! -path './.github/*' -exec dirname {} \; | sed 's#^\./##' | LC_ALL=C sort >"$tmp/found"
datamods=
[ ! -d "$data" ] || datamods=$data
for d in $tagged $untagged $datamods; do echo "$d"; done | LC_ALL=C sort >"$tmp/listed"
if ! cmp -s "$tmp/found" "$tmp/listed"; then
    echo "Modules in the tree:"
    cat "$tmp/found"
    fail "The modules in the tree differ from the ones .github/release-checks.sh lists: $(tr '\n' ' ' <"$tmp/listed")"
fi
path=$(go list -m)
echo "go.mod: $path"
[ "$path" = "$prefix" ] || fail "go.mod declares $path, but the tag $version needs $prefix"
# The data module declares its path below the SDK's and nothing else: no require, no replace, so it
# can never pull a module into anyone's build.
for d in $datamods; do
    path=$(cd "$d" && go list -m)
    echo "$d/go.mod: $path"
    [ "$path" = "$prefix/$d" ] || fail "$d/go.mod declares $path, not $prefix/$d"
    (cd "$d" && go mod edit -json) >"$tmp/data.json"
    if ! grep -q '"Require": null' "$tmp/data.json" || ! grep -q '"Replace": null' "$tmp/data.json"; then
        cat "$tmp/data.json"
        fail "$d/go.mod requires or replaces a module; it holds test data and must require nothing"
    fi
    [ -z "$(find "$d" -name '*.go')" ] || fail "$d holds Go files; it is a module of test data only"
done

# The SDK module has no replace directive and requires no module of this repo; each nested module
# requires it at the release version. The replace directives build it from this tree, but a consumer
# ignores them and resolves exactly the required version.
section "Requirements of the SDK module"
if go mod edit -json | grep -q '"Replace": \['; then
    fail "go.mod has a replace directive; only the nested modules may have one"
fi
bad=0
for d in $tagged $untagged; do
    main=$(cd "$d" && go list -m)
    (cd "$d" && go mod graph) >"$tmp/graph"
    awk -v main="$main" -v p="$prefix" '$1 == main { split($2, r, "@"); if (r[1] == p || index(r[1], p "/") == 1) print $2 }' \
        "$tmp/graph" >"$tmp/requires"
    if [ "$d" = "$tagged" ] && [ -s "$tmp/requires" ]; then
        echo "::error::go.mod requires a module of this repo: $(tr '\n' ' ' <"$tmp/requires")"
        bad=1
    fi
    if [ "$d" != "$tagged" ] && [ ! -s "$tmp/requires" ]; then
        echo "::error::$d does not require $prefix"
        bad=1
    fi
    while read -r req; do
        echo "$d requires $req"
        if [ "${req#*@}" != "$version" ]; then
            echo "::error::$d requires ${req%@*} at ${req#*@}, but the release is $version"
            bad=1
        fi
    done <"$tmp/requires"
done
[ "$bad" = 0 ] || exit 1

# The downloaded dependencies match go.sum, and go mod tidy would change nothing.
for d in $tagged $untagged; do
    section "go mod verify and go mod tidy: $d"
    (cd "$d" && go mod download && go mod verify && go mod tidy -diff)
done

section "gofmt"
unformatted=$(gofmt -l .)
if [ -n "$unformatted" ]; then
    echo "$unformatted"
    fail "gofmt found unformatted files"
fi

# go vet compiles the tests too, so the e2e tests and the sample build here as well. -o /dev/null,
# or go build writes the sample's binary into the tree.
for d in $tagged $untagged; do
    section "go build and go vet: $d"
    (cd "$d" && go build -o /dev/null ./... && go vet ./...)
done

# Unit and conformance tests as in CI. The e2e tests need a cluster and stay out.
section "Unit and conformance tests"
make test

section "golangci-lint $lint_version"
GOBIN="$tmp/bin" go install "github.com/golangci/golangci-lint/v2/cmd/golangci-lint@$lint_version"
for d in $tagged $untagged; do
    echo "-- $d"
    (cd "$d" && "$tmp/bin/golangci-lint" run --config "$root/.golangci.yml" ./...)
done

# Each depguard layer rule fires: a copy of the module gets one forbidden import per layer, and lint
# must name every rule. A rule whose files glob matches nothing would otherwise pass forever. The
# probes are external test packages, so they cannot close an import cycle that stops lint early.
section "Layer rules"
mkdir "$tmp/probe"
cp -R "$root/." "$tmp/probe/"
probe() { # probe <dir> <package> <forbidden import>
    printf 'package %s_test\n\nimport _ "%s"\n' "$2" "$3" >"$tmp/probe/$1/zz_layer_probe_test.go"
}
probe api/failure failure "$prefix/auth"
probe auth auth "$prefix/api/failure"
probe queryclient queryclient "$prefix/ingest/source"
probe ingestclient ingestclient "$prefix/queryclient"
probe internal/lifecycle lifecycle "$prefix/auth"
(cd "$tmp/probe" && "$tmp/bin/golangci-lint" run --config "$root/.golangci.yml" ./...) >"$tmp/probe.out" 2>&1 || true
for rule in api auth query ingest internal; do
    grep -q "zz_layer_probe_test.go.*layer rule $rule:" "$tmp/probe.out" || {
        cat "$tmp/probe.out"
        fail "The depguard rule $rule did not fire on a forbidden import"
    }
    echo "rule $rule fires"
done

# The zip the proxy builds from the tag: the repo without the modules nested in it.
section "Module zip"
if [ -n "$commit" ]; then
    repo=$root
    rev=$commit
else
    repo=$tmp/repo
    mkdir "$repo"
    cp -R "$root/." "$repo/"
    git -C "$repo" init -q
    git -C "$repo" add -Af .
    git -C "$repo" -c user.name=release-checks -c user.email=release-checks@localhost commit -q -m "$version"
    rev=HEAD
fi
GOTOOLCHAIN=$tools_toolchain go build -C "$root/.github/modzip" -o "$tmp/modzip" .
mkdir -p "$out"
"$tmp/modzip" -repo "$repo" -rev "$rev" -version "$version" -out "$out" $tagged >"$tmp/go.sum"
mv "$tmp/go.sum" "$out/go.sum"
cat "$out/go.sum"

# The zip holds the module: its go.mod, the LICENSE and the packages, and none of the modules
# nested in it. A wrong module directory gives a zip that is valid but holds almost nothing, and the
# proxy would keep it for good.
mkdir "$tmp/zipls"
cat >"$tmp/zipls/main.go" <<'EOF'
package main

import (
	"archive/zip"
	"fmt"
	"os"
)

func main() {
	r, err := zip.OpenReader(os.Args[1])
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	for _, f := range r.File {
		fmt.Println(f.Name)
	}
}
EOF
go run "$tmp/zipls/main.go" "$out/$prefix/@v/$version.zip" | sed "s#^$prefix@$version/##" >"$tmp/zipped"
echo "$(wc -l <"$tmp/zipped") files in the zip, $(wc -c <"$out/$prefix/@v/$version.zip") bytes"
bad=0
for want in go.mod LICENSE api/ auth/ internal/ queryclient/ ingestclient/ ingest/source/; do
    case $want in
    */) grep -q "^$want" "$tmp/zipped" ;;
    *) grep -qx "$want" "$tmp/zipped" ;;
    esac || {
        echo "::error::The module zip has no $want"
        bad=1
    }
done
# The data module by name, present or not: an export without conformance/go.mod would put the
# whole suite in the zip.
for unwanted in $untagged $data .github/modzip; do
    if grep -q "^$unwanted/" "$tmp/zipped"; then
        echo "::error::The module zip holds $unwanted, a module of its own"
        bad=1
    fi
done
[ "$bad" = 0 ] || exit 1

# A new module requires the SDK module by version alone, without replace directives, and builds
# every package of it. Go takes the SDK module from the zip above, checked against its go.sum lines,
# and everything else from the module cache. The build list must hold exactly one module of this
# repo, the SDK module at the release version, and the module needs a LICENSE: pkg.go.dev shows no
# documentation without one. The module cache serves as the proxy for everything else, so it first
# gets every module in the SDK module's build list, which covers a consumer's. go mod download all
# records sums in go.sum, so it runs on a copy of the tree.
section "A consumer builds the module by version"
mkdir "$tmp/download"
cp -R "$root/." "$tmp/download/"
(cd "$tmp/download" && go mod download all)
GOPROXY="file://$out,file://$(go env GOMODCACHE)/cache/download"
GOFLAGS=-mod=mod
GONOSUMDB=$prefix
export GOPROXY GOFLAGS GONOSUMDB
echo "-- $prefix@$version"
consumer=$tmp/consumer
mkdir "$consumer"
cp "$out/go.sum" "$consumer/go.sum"
(
    cd "$consumer"
    go mod init example.com/consumer
    go get "$prefix@$version"
    go build "$prefix/..."
)
(cd "$consumer" && go list -m all) | awk -v p="$prefix" '$1 == p || index($1, p "/") == 1' >"$tmp/selected"
sed 's/^/  /' "$tmp/selected"
[ "$(cat "$tmp/selected")" = "$prefix $version" ] ||
    fail "A consumer of $prefix@$version must get exactly one module of this repo, $prefix $version"
dir=$(cd "$consumer" && go list -m -f '{{.Dir}}' "$prefix")
[ -f "$dir/LICENSE" ] || fail "$prefix@$version has no LICENSE"

section "Release $version passed every check"
