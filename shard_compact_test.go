package slidingcache

import (
	"bytes"
	"go/ast"
	"go/parser"
	"go/printer"
	"go/token"
	"strings"
	"testing"
)

// TestCompactFingerprintShardMirrorsCompactShard keeps the two compact shards
// from drifting apart: compactFingerprintShard spells out the store, count and
// sweep of compactShard for its own key type (see compactFingerprintShard), so
// the source of each pair must be the same but for that type.
//
// The bodies are compared as go/printer prints them, comments left out, with
// no normalization at all: they never name the key type, the receiver type or
// the embedded shard. The signatures are compared with one normalization, the
// type of the key parameter, "key fingerprint" read as "key string", and are
// read field by field, so that line wrapping does not count. The receivers
// must have the same name, since the bodies refer to it.
func TestCompactFingerprintShardMirrorsCompactShard(t *testing.T) {
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, "shard_compact.go", nil, 0)
	if err != nil {
		t.Fatalf("parsing shard_compact.go: %v", err)
	}
	methods := methodsByReceiverType(file)
	for _, name := range []string{"store", "count", "sweep"} {
		byString, okString := methods["compactShard"][name]
		byFingerprint, okFingerprint := methods["compactFingerprintShard"][name]
		if !okString || !okFingerprint {
			t.Fatalf("%s: declared on compactShard %t, on compactFingerprintShard %t, want both",
				name, okString, okFingerprint)
		}
		if a, b := byString.Recv.List[0].Names[0].Name, byFingerprint.Recv.List[0].Names[0].Name; a != b {
			t.Fatalf("%s: receivers named %s and %s, want one name", name, a, b)
		}
		signature := strings.Replace(signatureOf(t, fset, byFingerprint), "key fingerprint", "key string", 1)
		if want := signatureOf(t, fset, byString); signature != want {
			t.Fatalf("%s: signatures differ beyond the key type:\n%s\n%s", name, want, signature)
		}
		if a, b := printed(t, fset, byString.Body), printed(t, fset, byFingerprint.Body); a != b {
			t.Fatalf("%s: bodies differ:\ncompactShard:\n%s\ncompactFingerprintShard:\n%s", name, a, b)
		}
	}
}

// methodsByReceiverType indexes the pointer-receiver methods of file by the
// name of their receiver type, then by their own name.
func methodsByReceiverType(file *ast.File) map[string]map[string]*ast.FuncDecl {
	methods := map[string]map[string]*ast.FuncDecl{}
	for _, decl := range file.Decls {
		fn, ok := decl.(*ast.FuncDecl)
		if !ok || fn.Recv == nil {
			continue
		}
		star, ok := fn.Recv.List[0].Type.(*ast.StarExpr)
		if !ok {
			continue
		}
		receiver, ok := star.X.(*ast.Ident)
		if !ok {
			continue
		}
		if methods[receiver.Name] == nil {
			methods[receiver.Name] = map[string]*ast.FuncDecl{}
		}
		methods[receiver.Name][fn.Name.Name] = fn
	}
	return methods
}

// signatureOf returns the parameters and results of fn one per line, as
// "names type", so that how the declaration wraps its lines does not count.
func signatureOf(t *testing.T, fset *token.FileSet, fn *ast.FuncDecl) string {
	t.Helper()
	var lines []string
	for _, fields := range []*ast.FieldList{fn.Type.Params, fn.Type.Results} {
		if fields == nil {
			continue
		}
		for _, field := range fields.List {
			names := make([]string, 0, len(field.Names)+1)
			for _, name := range field.Names {
				names = append(names, name.Name)
			}
			lines = append(lines, strings.Join(append(names, printed(t, fset, field.Type)), " "))
		}
		lines = append(lines, "--")
	}
	return strings.Join(lines, "\n")
}

func printed(t *testing.T, fset *token.FileSet, node ast.Node) string {
	t.Helper()
	var out bytes.Buffer
	if err := printer.Fprint(&out, fset, node); err != nil {
		t.Fatalf("printing: %v", err)
	}
	return out.String()
}
