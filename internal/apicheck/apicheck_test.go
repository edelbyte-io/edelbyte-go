// Package apicheck compares the module's exported API with the committed testdata/sdk.api, so a
// change to the public surface is always a reviewed diff. After an intended change, run
// `go test ./internal/apicheck -update` and commit the file with the change.
package apicheck

import (
	"flag"
	"fmt"
	"go/build"
	"go/importer"
	"go/token"
	"go/types"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
)

const (
	modulePath = "go.edelbyte.io/sdk"
	moduleRoot = "../.."
	dumpFile   = "testdata/sdk.api"
)

var update = flag.Bool("update", false, "rewrite "+dumpFile+" from the current sources")

func TestPublicAPI(t *testing.T) {
	pkgs, err := publicPackages()
	if err != nil {
		t.Fatal(err)
	}
	imp := importer.ForCompiler(token.NewFileSet(), "source", nil)
	var lines []string
	for _, path := range pkgs {
		pkg, err := imp.Import(path)
		if err != nil {
			t.Fatalf("type-check %s: %v", path, err)
		}
		lines = append(lines, describe(pkg)...)
	}
	sort.Strings(lines)
	got := strings.Join(lines, "\n") + "\n"

	if *update {
		if err := os.WriteFile(dumpFile, []byte(got), 0o644); err != nil {
			t.Fatal(err)
		}
		return
	}
	raw, err := os.ReadFile(dumpFile)
	if err != nil {
		t.Fatalf("%v (run go test ./internal/apicheck -update)", err)
	}
	want := strings.ReplaceAll(string(raw), "\r\n", "\n")
	if got == want {
		return
	}
	added, removed := diff(strings.Split(want, "\n"), strings.Split(got, "\n"))
	t.Errorf("the public API differs from %s; if the change is intended, run go test ./internal/apicheck -update\n"+
		"removed:\n%s\nadded:\n%s", dumpFile, indent(removed), indent(added))
}

// publicPackages lists the import paths of the module's packages that callers can import: not
// under internal/, not in a nested module, not test data.
func publicPackages() ([]string, error) {
	var pkgs []string
	err := filepath.WalkDir(moduleRoot, func(dir string, d fs.DirEntry, err error) error {
		if err != nil || !d.IsDir() {
			return err
		}
		rel, _ := filepath.Rel(moduleRoot, dir)
		rel = filepath.ToSlash(rel)
		name := d.Name()
		if rel != "." {
			if name == "internal" || name == "testdata" || strings.HasPrefix(name, ".") || strings.HasPrefix(name, "_") {
				return filepath.SkipDir
			}
			if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
				return filepath.SkipDir
			}
		}
		if _, err := build.ImportDir(dir, 0); err != nil {
			return nil // no non-test Go files here
		}
		path := modulePath
		if rel != "." {
			path += "/" + rel
		}
		pkgs = append(pkgs, path)
		return nil
	})
	return pkgs, err
}

// describe writes one line per exported name, in the form of the Go distribution's api files:
// "pkg <path>, <declaration>". Struct fields, interface methods and methods get their own line.
func describe(pkg *types.Package) []string {
	qual := func(p *types.Package) string {
		if p == pkg {
			return ""
		}
		return strings.TrimPrefix(p.Path(), modulePath+"/")
	}
	prefix := "pkg " + strings.TrimPrefix(pkg.Path(), modulePath+"/") + ", "
	var out []string
	add := func(s string) { out = append(out, prefix+s) }

	scope := pkg.Scope()
	for _, name := range scope.Names() {
		obj := scope.Lookup(name)
		if !obj.Exported() {
			continue
		}
		switch o := obj.(type) {
		case *types.Const:
			add(fmt.Sprintf("const %s %s = %s", name, types.TypeString(o.Type(), qual), o.Val().ExactString()))
		case *types.Var:
			add(fmt.Sprintf("var %s %s", name, types.TypeString(o.Type(), qual)))
		case *types.Func:
			sig := o.Type().(*types.Signature)
			tparams := ""
			if tp := sig.TypeParams(); tp.Len() > 0 {
				var ps []string
				for i := range tp.Len() {
					ps = append(ps, tp.At(i).Obj().Name()+" "+types.TypeString(tp.At(i).Constraint(), qual))
				}
				tparams = "[" + strings.Join(ps, ", ") + "]"
			}
			add("func " + name + tparams + sigString(sig, qual))
		case *types.TypeName:
			out = append(out, describeType(prefix, o, qual)...)
		}
	}
	return out
}

func describeType(prefix string, o *types.TypeName, qual types.Qualifier) []string {
	name := o.Name()
	if o.IsAlias() {
		return []string{prefix + fmt.Sprintf("type %s = %s", name, types.TypeString(o.Type(), qual))}
	}
	named, ok := o.Type().(*types.Named)
	if !ok {
		return nil
	}
	head := "type " + name
	if tp := named.TypeParams(); tp.Len() > 0 {
		var params []string
		for i := range tp.Len() {
			p := tp.At(i)
			params = append(params, p.Obj().Name()+" "+types.TypeString(p.Constraint(), qual))
		}
		head += "[" + strings.Join(params, ", ") + "]"
	}
	var out []string
	switch u := named.Underlying().(type) {
	case *types.Struct:
		out = append(out, prefix+head+" struct")
		for i := range u.NumFields() {
			f := u.Field(i)
			if !f.Exported() {
				continue
			}
			if f.Embedded() {
				out = append(out, prefix+fmt.Sprintf("%s struct, embedded %s", head, types.TypeString(f.Type(), qual)))
			} else {
				out = append(out, prefix+fmt.Sprintf("%s struct, %s %s", head, f.Name(), types.TypeString(f.Type(), qual)))
			}
		}
	case *types.Interface:
		out = append(out, prefix+head+" interface")
		sealed := false
		for i := range u.NumMethods() {
			m := u.Method(i)
			if !m.Exported() {
				sealed = true
				continue
			}
			out = append(out, prefix+fmt.Sprintf("%s interface, %s%s", head, m.Name(), signature(m, qual)))
		}
		if sealed {
			out = append(out, prefix+head+" interface, unexported methods")
		}
		if !u.IsMethodSet() {
			out = append(out, prefix+fmt.Sprintf("%s interface, constraint %s", head, types.TypeString(u, qual)))
		}
		return out
	default:
		out = append(out, prefix+head+" "+types.TypeString(u, qual))
	}

	// Methods on T and *T, promoted ones included: those are what a caller can call.
	value := types.NewMethodSet(named)
	pointer := types.NewMethodSet(types.NewPointer(named))
	for i := range pointer.Len() {
		m := pointer.At(i).Obj()
		if !m.Exported() {
			continue
		}
		recv := "*" + name
		if value.Lookup(m.Pkg(), m.Name()) != nil {
			recv = name
		}
		out = append(out, prefix+fmt.Sprintf("method (%s) %s%s", recv, m.Name(), signature(m, qual)))
	}
	return out
}

// signature leaves out parameter names: renaming one breaks no caller.
func signature(m types.Object, qual types.Qualifier) string {
	return sigString(m.Type().(*types.Signature), qual)
}

func sigString(sig *types.Signature, qual types.Qualifier) string {
	list := func(t *types.Tuple, variadic bool) []string {
		var out []string
		for i := range t.Len() {
			typ := t.At(i).Type()
			if variadic && i == t.Len()-1 {
				out = append(out, "..."+types.TypeString(typ.(*types.Slice).Elem(), qual))
			} else {
				out = append(out, types.TypeString(typ, qual))
			}
		}
		return out
	}
	s := "(" + strings.Join(list(sig.Params(), sig.Variadic()), ", ") + ")"
	switch res := list(sig.Results(), false); len(res) {
	case 0:
	case 1:
		s += " " + res[0]
	default:
		s += " (" + strings.Join(res, ", ") + ")"
	}
	return s
}

func diff(want, got []string) (added, removed []string) {
	inWant := map[string]bool{}
	for _, l := range want {
		inWant[l] = true
	}
	inGot := map[string]bool{}
	for _, l := range got {
		inGot[l] = true
		if l != "" && !inWant[l] {
			added = append(added, l)
		}
	}
	for _, l := range want {
		if l != "" && !inGot[l] {
			removed = append(removed, l)
		}
	}
	return added, removed
}

func indent(lines []string) string {
	if len(lines) == 0 {
		return "  (none)"
	}
	return "  " + strings.Join(lines, "\n  ")
}
