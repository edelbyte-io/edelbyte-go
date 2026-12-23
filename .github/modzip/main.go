// Command modzip builds the module zips the Go module proxy would serve for one version of
// modules in a Git repository. It writes them in the layout of a GOPROXY=file:// directory and
// prints their checksums as go.sum lines, the lines sum.golang.org records for that version.
//
// Usage: modzip -repo <worktree> -rev <commit> -version <vX.Y.Z> -out <dir> <module dir>...
package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"golang.org/x/mod/modfile"
	"golang.org/x/mod/module"
	"golang.org/x/mod/sumdb/dirhash"
	"golang.org/x/mod/zip"
)

func main() {
	log.SetFlags(0)
	log.SetPrefix("modzip: ")
	repo := flag.String("repo", ".", "worktree of the Git repository")
	rev := flag.String("rev", "HEAD", "commit to build the zips from")
	version := flag.String("version", "", "version of every module, such as v1.2.3")
	out := flag.String("out", "", "directory to write the GOPROXY=file:// layout to")
	flag.Parse()
	if *version == "" || *out == "" || flag.NArg() == 0 {
		log.Fatal("usage: modzip -repo <worktree> -rev <commit> -version <vX.Y.Z> -out <dir> <module dir>...")
	}
	root, err := filepath.Abs(*repo)
	if err != nil {
		log.Fatal(err)
	}

	// The proxy dates a version by its commit.
	unix, err := strconv.ParseInt(strings.TrimSpace(string(git(root, "log", "-1", "--format=%ct", *rev))), 10, 64)
	if err != nil {
		log.Fatal(err)
	}
	info, err := json.Marshal(struct {
		Version string
		Time    time.Time
	}{*version, time.Unix(unix, 0).UTC()})
	if err != nil {
		log.Fatal(err)
	}

	for _, arg := range flag.Args() {
		// A module at the repo root is ".": git and zip.CreateFromVCS name the root "", and with
		// "." CreateFromVCS returns a zip that holds almost nothing, without an error.
		dir := path.Clean(arg)
		if dir == "." {
			dir = ""
		}
		goMod := git(root, "cat-file", "blob", *rev+":"+path.Join(dir, "go.mod"))
		m := module.Version{Path: modfile.ModulePath(goMod), Version: *version}
		if err := module.Check(m.Path, m.Version); err != nil {
			log.Fatalf("%s: %v", arg, err)
		}
		escaped, err := module.EscapePath(m.Path)
		if err != nil {
			log.Fatal(err)
		}
		at := filepath.Join(*out, filepath.FromSlash(escaped), "@v")
		if err := os.MkdirAll(at, 0o755); err != nil {
			log.Fatal(err)
		}
		base := filepath.Join(at, m.Version)

		var z bytes.Buffer
		if err := zip.CreateFromVCS(&z, m, root, *rev, dir); err != nil {
			log.Fatalf("%s: %v", arg, err)
		}
		write(base+".zip", z.Bytes())
		write(base+".mod", goMod)
		write(base+".info", info)
		write(filepath.Join(at, "list"), []byte(m.Version+"\n"))

		sum, err := dirhash.HashZip(base+".zip", dirhash.Hash1)
		if err != nil {
			log.Fatal(err)
		}
		modSum, err := dirhash.Hash1([]string{"go.mod"}, func(string) (io.ReadCloser, error) {
			return io.NopCloser(bytes.NewReader(goMod)), nil
		})
		if err != nil {
			log.Fatal(err)
		}
		fmt.Printf("%s %s %s\n%s %s/go.mod %s\n", m.Path, m.Version, sum, m.Path, m.Version, modSum)
	}
}

func git(dir string, args ...string) []byte {
	cmd := exec.Command("git", args...)
	cmd.Dir = dir
	cmd.Stderr = os.Stderr
	b, err := cmd.Output()
	if err != nil {
		log.Fatalf("git %s: %v", strings.Join(args, " "), err)
	}
	return b
}

func write(name string, data []byte) {
	if err := os.WriteFile(name, data, 0o644); err != nil {
		log.Fatal(err)
	}
}
