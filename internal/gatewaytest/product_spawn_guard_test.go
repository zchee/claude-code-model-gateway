// Copyright 2026 The claude-code-model-gateway Authors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package gatewaytest_test

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"
)

const launchImport = "github.com/zchee/claude-code-model-gateway/internal/launch"

// spawnFunc is one function of a test source that calls the product's detached spawn: where it starts, and whether
// it also calls StartVerified or tests an error against ETXTBSY in a retry position.
type spawnFunc struct {
	at      string
	retries bool
}

// sourceNames are the names one test source uses for the packages the guard looks for.
type sourceNames struct {
	launch   string          // The name the source calls the launch package by; "" when it does not import it.
	inLaunch bool            // The source belongs to package launch itself, which calls SpawnDetached unqualified.
	errnos   map[string]bool // The names of syscall and golang.org/x/sys/unix.
}

func namesOf(f *ast.File, rel string) sourceNames {
	n := sourceNames{errnos: make(map[string]bool), inLaunch: f.Name.Name == "launch" && filepath.ToSlash(filepath.Dir(rel)) == "internal/launch"}
	for _, imp := range f.Imports {
		path, err := strconv.Unquote(imp.Path.Value)
		if err != nil {
			continue
		}
		name := filepath.Base(path)
		if imp.Name != nil {
			name = imp.Name.Name
		}
		switch path {
		case launchImport:
			n.launch = name
		case "syscall", "golang.org/x/sys/unix":
			n.errnos[name] = true
		}
	}
	return n
}

// spawns reports whether call calls the product's launch.SpawnDetached.
func (n sourceNames) spawns(call *ast.CallExpr) bool {
	switch fun := call.Fun.(type) {
	case *ast.SelectorExpr:
		x, ok := fun.X.(*ast.Ident)
		return ok && n.launch != "" && x.Name == n.launch && fun.Sel.Name == "SpawnDetached"
	case *ast.Ident:
		return n.inLaunch && fun.Name == "SpawnDetached"
	default:
		return false
	}
}

// isBusy reports whether e names syscall.ETXTBSY or unix.ETXTBSY.
func (n sourceNames) isBusy(e ast.Expr) bool {
	sel, ok := e.(*ast.SelectorExpr)
	if !ok {
		return false
	}
	x, ok := sel.X.(*ast.Ident)
	return ok && n.errnos[x.Name] && sel.Sel.Name == "ETXTBSY"
}

// busyTest reports whether node tests an error against ETXTBSY: a call that takes it as an argument, such as
// errors.Is, or a comparison with it.
func (n sourceNames) busyTest(node ast.Node) bool {
	switch e := node.(type) {
	case *ast.CallExpr:
		return slices.ContainsFunc(e.Args, n.isBusy)
	case *ast.BinaryExpr:
		return (e.Op == token.EQL || e.Op == token.NEQ) && (n.isBusy(e.X) || n.isBusy(e.Y))
	default:
		return false
	}
}

// own visits root and everything below it except the function literals nested in it, which are judged as functions
// of their own.
func own(root ast.Node, visit func(ast.Node)) {
	ast.Inspect(root, func(node ast.Node) bool {
		if _, nested := node.(*ast.FuncLit); nested && node != root {
			return false
		}
		if node != nil {
			visit(node)
		}
		return true
	})
}

// callsSpawn reports whether the statements of body, not counting nested function literals, call the spawn.
func (n sourceNames) callsSpawn(body []ast.Stmt) bool {
	found := false
	for _, stmt := range body {
		own(stmt, func(node ast.Node) {
			if call, ok := node.(*ast.CallExpr); ok && n.spawns(call) {
				found = true
			}
		})
	}
	return found
}

// judge reads one function body on its own statements. A test against ETXTBSY is in a retry position when it lies
// inside a for or range statement, or in the condition of an if statement or a case whose body calls the spawn.
func (n sourceNames) judge(body *ast.BlockStmt) (spawns, retries bool) {
	inside := func(inner, outer ast.Node) bool { return outer.Pos() <= inner.Pos() && inner.End() <= outer.End() }
	var loops, tests []ast.Node
	type branch struct {
		cond []ast.Expr
		body []ast.Stmt
	}
	var branches []branch
	own(body, func(node ast.Node) {
		switch node := node.(type) {
		case *ast.CallExpr:
			if n.spawns(node) {
				spawns = true
			}
			if sel, ok := node.Fun.(*ast.SelectorExpr); ok && sel.Sel.Name == "StartVerified" {
				retries = true
			}
		case *ast.ForStmt, *ast.RangeStmt:
			loops = append(loops, node)
		case *ast.IfStmt:
			branches = append(branches, branch{cond: []ast.Expr{node.Cond}, body: node.Body.List})
		case *ast.CaseClause:
			branches = append(branches, branch{cond: node.List, body: node.Body})
		}
		if n.busyTest(node) {
			tests = append(tests, node)
		}
	})
	for _, test := range tests {
		for _, loop := range loops {
			retries = retries || inside(test, loop)
		}
		for _, b := range branches {
			for _, cond := range b.cond {
				retries = retries || (inside(test, cond) && n.callsSpawn(b.body))
			}
		}
	}
	return spawns, retries
}

// moduleRoot returns the root of this module: two directories above the package, holding its go.mod.
func moduleRoot(t *testing.T) string {
	t.Helper()
	wd, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	root := filepath.Dir(filepath.Dir(wd))
	data, err := os.ReadFile(filepath.Join(root, "go.mod"))
	if err != nil {
		t.Fatalf("fixture error: the module root above the package: %v", err)
	}
	if !strings.HasPrefix(string(data), "module github.com/zchee/claude-code-model-gateway\n") {
		t.Fatalf("fixture error: %s/go.mod is not this module's", root)
	}
	return root
}

// spawnFuncs parses every test source under root/internal, skipping testdata, vendor, hidden and underscore
// directories and nested modules as the venue lint does, and returns every function, a declaration or a function
// literal, whose own statements call the product's detached spawn.
func spawnFuncs(t *testing.T, root string) []spawnFunc {
	t.Helper()
	var funcs []spawnFunc
	internal := filepath.Join(root, "internal")
	err := filepath.WalkDir(internal, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			name := d.Name()
			if path != internal && (name == "testdata" || name == "vendor" || strings.HasPrefix(name, ".") || strings.HasPrefix(name, "_")) {
				return filepath.SkipDir
			}
			if _, err := os.Lstat(filepath.Join(path, "go.mod")); err == nil {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(path, "_test.go") {
			return nil
		}
		fset := token.NewFileSet()
		f, err := parser.ParseFile(fset, path, nil, parser.SkipObjectResolution)
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		rel = filepath.ToSlash(rel)
		names := namesOf(f, rel)
		ast.Inspect(f, func(node ast.Node) bool {
			var body *ast.BlockStmt
			kind := "function literal"
			switch fn := node.(type) {
			case *ast.FuncDecl:
				body, kind = fn.Body, "func "+fn.Name.Name
			case *ast.FuncLit:
				body = fn.Body
			}
			if body == nil {
				return true
			}
			if spawns, retries := names.judge(body); spawns {
				funcs = append(funcs, spawnFunc{at: rel + ":" + strconv.Itoa(fset.Position(node.Pos()).Line) + " (" + kind + ")", retries: retries})
			}
			return true
		})
		return nil
	})
	if err != nil {
		t.Fatalf("scan the internal tree: %v", err)
	}
	return funcs
}

// TestProductSpawnIsNotRetried guards the boundary where a test hands an image to the product's own detached spawn,
// whose result must stay the product's.
//
// It parses every test source under internal/ and judges each function, a declaration or a function literal, on its
// own statements: a function that calls launch.SpawnDetached must not call StartVerified, and must not test an
// error against syscall.ETXTBSY or unix.ETXTBSY in a retry position, that is inside a for or range statement, or in
// the condition of an if statement or a case whose body calls the spawn again. It fails when it finds no function
// that calls the spawn, so it never passes vacuously.
//
// It does not establish that no retry reaches the spawn through another helper, a nested function literal or
// another file; nor a retry that never names ETXTBSY, such as one that retries every error; nor the absence of a
// new bare start of a staged image elsewhere. Code review covers those; this row does not claim them.
func TestProductSpawnIsNotRetried(t *testing.T) {
	funcs := spawnFuncs(t, moduleRoot(t))
	tests := map[string]struct {
		// flagged selects the functions that call the spawn and that the row forbids.
		flagged func(spawnFunc) bool
	}{
		"success: no function that calls the product's detached spawn retries a busy image or starts a staged image through StartVerified": {
			flagged: func(f spawnFunc) bool { return f.retries },
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			if len(funcs) == 0 {
				t.Fatalf("no function under internal/ calls the product's detached spawn; the row would pass without judging anything")
			}
			var got []string
			for _, f := range funcs {
				if tt.flagged(f) {
					got = append(got, f.at)
				}
			}
			if diff := gocmp.Diff([]string(nil), got); diff != "" {
				t.Errorf("functions that retry around the product's detached spawn (-want +got):\n%s", diff)
			}
			for _, f := range funcs {
				t.Logf("judged %s", f.at)
			}
		})
	}
}
