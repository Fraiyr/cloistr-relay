package logging_test

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"strings"
	"testing"

	"github.com/nbd-wtf/go-nostr"

	"git.aegis-hq.xyz/coldforge/cloistr-relay/internal/logging"
)

func TestPrivateMessagesAreNotNamed(t *testing.T) {
	id, key := strings.Repeat("a", 64), strings.Repeat("b", 64)
	for kind, private := range map[int]bool{1: false, 30078: false, 4: true, 13: true, 1059: true, 1060: true, 24133: true, 23194: true, 23195: true} {
		evt := &nostr.Event{ID: id, PubKey: key, Kind: kind}
		gotID, gotKey := logging.EventID(evt), logging.EventKey(evt)
		if private && (strings.Contains(id, gotID) || strings.Contains(key, gotKey)) {
			t.Errorf("kind %d: %s %s", kind, gotID, gotKey)
		}
		if !private && (gotID != id[:16] || gotKey != key[:16]) {
			t.Errorf("kind %d: %s %s", kind, gotID, gotKey)
		}
	}
	if got := logging.EventID(&nostr.Event{ID: "ab"}); got != "ab" {
		t.Errorf("short id: %q", got)
	}
}

// No log line or trace names an event by its bare id or key: a new one that does
// would name private messages too.
func TestLogsNameEventsThroughHere(t *testing.T) {
	checked := 0
	err := filepath.WalkDir("../..", func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() && d.Name() != ".." && (strings.HasPrefix(d.Name(), ".") || d.Name() == "node_modules") {
			return filepath.SkipDir
		}
		if d.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return nil
		}
		fset := token.NewFileSet()
		f, err := parser.ParseFile(fset, path, nil, 0)
		if err != nil {
			return err
		}
		ast.Inspect(f, func(n ast.Node) bool {
			call, ok := n.(*ast.CallExpr)
			if !ok || !logs(call) {
				return true
			}
			checked++
			for _, arg := range call.Args {
				ast.Inspect(arg, func(n ast.Node) bool {
					if c, ok := n.(*ast.CallExpr); ok && strings.HasPrefix(fmt.Sprint(name(c.Fun)), "logging.Event") {
						return false
					}
					if s, ok := n.(*ast.SelectorExpr); ok && (s.Sel.Name == "ID" || s.Sel.Name == "PubKey") && isEvent(s.X) {
						t.Errorf("%s: use logging.EventID or logging.EventKey", fset.Position(s.Pos()))
					}
					return true
				})
			}
			return true
		})
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if checked < 200 {
		t.Errorf("only %d log calls found", checked)
	}
}

func logs(call *ast.CallExpr) bool {
	s, ok := call.Fun.(*ast.SelectorExpr)
	if !ok {
		return false
	}
	switch s.Sel.Name {
	case "Printf", "Println", "Print", "Fatalf", "Info", "Warn", "Error", "Debug", "SetAttribute":
		return true
	}
	return false
}

// isEvent goes by the names events have in this code.
func isEvent(x ast.Expr) bool {
	n := strings.ToLower(name(x))
	return strings.HasSuffix(n, "evt") || strings.HasSuffix(n, "event") || n == "ev" || n == "e"
}

func name(x ast.Expr) string {
	switch x := x.(type) {
	case *ast.Ident:
		return x.Name
	case *ast.SelectorExpr:
		return name(x.X) + "." + x.Sel.Name
	}
	return ""
}
