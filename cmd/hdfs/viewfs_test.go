package main

import (
	"errors"
	"testing"

	"github.com/colinmarc/hdfs/v2/hadoopconf"
)

func TestSplitHDFSURL(t *testing.T) {
	cases := []struct {
		in     string
		scheme string
		host   string
		path   string
	}{
		{"hdfs://nn:9000/a/b?c#d", "hdfs", "nn:9000", "/a/b?c#d"},
		{"viewfs://mt/a%20b", "viewfs", "mt", "/a%20b"},
		{"hdfs://nn:9000", "hdfs", "nn:9000", "/"},
		{"/no/scheme", "", "", "/no/scheme"},
		{"relative/x", "", "", "relative/x"},
		{"a:b://c", "", "", "a:b://c"},
	}
	for _, c := range cases {
		scheme, host, p := splitHDFSURL(c.in)
		if scheme != c.scheme || host != c.host || p != c.path {
			t.Errorf("splitHDFSURL(%q) = (%q,%q,%q), want (%q,%q,%q)",
				c.in, scheme, host, p, c.scheme, c.host, c.path)
		}
	}
}

func TestNormalizePathsViewfs(t *testing.T) {
	t.Setenv("HADOOP_USER_NAME", "bob")

	conf := hadoopconf.HadoopConf{
		"fs.defaultFS":                         "viewfs://mt",
		"fs.viewfs.mounttable.mt.link./user":   "hdfs://ns1/user2",
		"fs.viewfs.mounttable.mt.link./data":   "hdfs://ns2/data2",
		"fs.viewfs.mounttable.mt.linkFallback": "hdfs://fb",
	}

	cases := []struct {
		name     string
		conf     hadoopconf.HadoopConf
		in       string
		wantPath string
		wantNN   string
	}{
		{"explicit viewfs", conf, "viewfs://mt/user/a", "/user2/a", "ns1"},
		{"explicit viewfs empty host", conf, "viewfs:///user/a", "/user2/a", "ns1"},
		{"default viewfs absolute", conf, "/user/a", "/user2/a", "ns1"},
		{"default viewfs relative", conf, "rel", "/user2/bob/rel", "ns1"},
		{"default viewfs fallback", conf, "/other/x", "/other/x", "fb"},
		{"default viewfs keeps special chars", conf, "viewfs://mt/data/100%done#1.txt", "/data2/100%done#1.txt", "ns2"},
		{"hdfs explicit", conf, "hdfs://nn:9000/x", "/x", "nn:9000"},
		{"hdfs empty authority falls back to default FS", hadoopconf.HadoopConf{"fs.defaultFS": "hdfs://nn:9000"}, "hdfs:///x", "/x", ""},
		{"hdfs relative untouched (resolved later)", hadoopconf.HadoopConf{"fs.defaultFS": "hdfs://nn:9000"}, "rel/x", "rel/x", ""},
		{"default viewfs cwd", conf, "", "/user2/bob", "ns1"},
		{"default viewfs cwd custom homedir", hadoopconf.HadoopConf{
			"fs.defaultFS":                         "viewfs://mt",
			"fs.viewfs.mounttable.mt.homedir":      "/home",
			"fs.viewfs.mounttable.mt.link./home":   "hdfs://hn/home2",
			"fs.viewfs.mounttable.mt.linkFallback": "hdfs://fb",
		}, "", "/home2/bob", "hn"},
		{"hdfs cwd stays relative", hadoopconf.HadoopConf{"fs.defaultFS": "hdfs://nn:9000"}, "", ".", ""},
	}

	for _, c := range cases {
		paths, nn, err := normalizePathsWithConf(c.conf, []string{c.in}, "bob")
		if err != nil {
			t.Errorf("%s: unexpected error: %v", c.name, err)
			continue
		}
		if len(paths) != 1 || paths[0] != c.wantPath || nn != c.wantNN {
			t.Errorf("%s: = (%v, %q), want ([%q], %q)", c.name, paths, nn, c.wantPath, c.wantNN)
		}
	}

	// No mount point and no fallback.
	if _, _, err := normalizePathsWithConf(hadoopconf.HadoopConf{"fs.defaultFS": "viewfs://mt"}, []string{"/nope"}, "bob"); err == nil {
		t.Error("expected error for a path without a mount point")
	}

	// Mixed target nameservices in one invocation.
	_, _, err := normalizePathsWithConf(conf, []string{"/user/a", "/data/b"}, "bob")
	if !errors.Is(err, errMultipleNamenodeUrls) {
		t.Errorf("mixed nameservices: got %v, want errMultipleNamenodeUrls", err)
	}
}
