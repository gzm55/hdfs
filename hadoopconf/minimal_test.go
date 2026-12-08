package hadoopconf

import (
	"bytes"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"reflect"
	"runtime"
	"strconv"
	"strings"
	"testing"
)

func TestMinimalKeepsNeededKeys(t *testing.T) {
	conf := HadoopConf{
		"fs.defaultFS":                     "hdfs://nn:8020",
		"dfs.nameservices":                 "ns1",
		"dfs.ha.namenodes.ns1":             "nn1,nn2",
		"dfs.namenode.rpc-address.ns1.nn1": "nn1:8020",
		"hadoop.security.authentication":   "kerberos",
		"dfs.client.socket-timeout":        "60000",
		"io.file.buffer.size":              "4096",
		"mapreduce.framework.name":         "yarn",
	}

	got := conf.Minimal()

	for _, dropped := range []string{"io.file.buffer.size", "mapreduce.framework.name"} {
		if _, ok := got[dropped]; ok {
			t.Errorf("Minimal kept unrelated key %q", dropped)
		}
	}

	for _, kept := range []string{
		"fs.defaultFS",
		"dfs.nameservices",
		"dfs.ha.namenodes.ns1",
		"dfs.namenode.rpc-address.ns1.nn1",
		"hadoop.security.authentication",
		"dfs.client.socket-timeout",
	} {
		if _, ok := got[kept]; !ok {
			t.Errorf("Minimal dropped needed key %q", kept)
		}
	}
}

func TestMarshalXMLFileRoundTrip(t *testing.T) {
	conf := HadoopConf{
		"fs.defaultFS":     "hdfs://nn:8020",
		"dfs.nameservices": "ns1",
	}

	var buf bytes.Buffer
	if err := conf.MarshalXMLFile(&buf); err != nil {
		t.Fatalf("MarshalXMLFile: %v", err)
	}

	out := buf.String()
	if !strings.Contains(out, "<configuration>") {
		t.Errorf("output missing <configuration> root: %s", out)
	}
	if strings.Contains(out, "<propertyList") {
		t.Errorf("output has <propertyList> root: %s", out)
	}

	back, err := parseXML(buf.Bytes())
	if err != nil {
		t.Fatalf("re-parse output: %v", err)
	}
	if !reflect.DeepEqual(back, conf) {
		t.Errorf("round-trip mismatch: got %v want %v", back, conf)
	}
}

// TestMinimalCoversSourceConfReads guards against drift between the keys the
// client reads via conf["..."] and the minimal-config allowlist: any new key
// that is not covered makes this test fail.
func TestMinimalCoversSourceConfReads(t *testing.T) {
	_, thisFile, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("cannot determine source location")
	}
	root := filepath.Dir(filepath.Dir(thisFile))

	type read struct {
		key    string
		prefix bool
	}
	var reads []read

	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			switch d.Name() {
			case ".git", "vendor", "testdata":
				return fs.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(path, ".go") ||
			strings.HasSuffix(path, "_test.go") ||
			strings.HasSuffix(path, ".pb.go") {
			return nil
		}

		fset := token.NewFileSet()
		f, err := parser.ParseFile(fset, path, nil, 0)
		if err != nil {
			return err
		}

		ast.Inspect(f, func(n ast.Node) bool {
			idx, ok := n.(*ast.IndexExpr)
			if !ok {
				return true
			}
			if id, ok := idx.X.(*ast.Ident); !ok || id.Name != "conf" {
				return true
			}
			key, prefix := indexKey(idx.Index)
			if key != "" {
				reads = append(reads, read{key: key, prefix: prefix})
			}
			return true
		})
		return nil
	})
	if err != nil {
		t.Fatalf("scan sources: %v", err)
	}
	if len(reads) == 0 {
		t.Fatal("no conf[...] reads found; scan is broken")
	}

	for _, r := range reads {
		if r.prefix {
			if !isMinimalKey(r.key + "x") {
				t.Errorf("minimal config misses dynamic key prefix %q (read via conf[...])", r.key)
			}
		} else if !isMinimalKey(r.key) {
			t.Errorf("minimal config misses key %q (read via conf[...])", r.key)
		}
	}
}

// indexKey returns the string key of a conf[...] index expression. For
// concatenations like conf["dfs.ha.namenodes."+ns] it returns the leading
// literal and reports it as a prefix.
func indexKey(expr ast.Expr) (key string, prefix bool) {
	switch e := expr.(type) {
	case *ast.BasicLit:
		if e.Kind == token.STRING {
			if s, err := strconv.Unquote(e.Value); err == nil {
				return s, false
			}
		}
	case *ast.BinaryExpr:
		if s, ok := leadingLiteral(e); ok {
			return s, true
		}
	}
	return "", false
}

func leadingLiteral(expr ast.Expr) (string, bool) {
	switch e := expr.(type) {
	case *ast.BasicLit:
		if e.Kind == token.STRING {
			if s, err := strconv.Unquote(e.Value); err == nil {
				return s, true
			}
		}
	case *ast.BinaryExpr:
		return leadingLiteral(e.X)
	}
	return "", false
}
