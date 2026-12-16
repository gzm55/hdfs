package hadoopconf

import "testing"

func TestDefaultFS(t *testing.T) {
	cases := []struct {
		conf           HadoopConf
		wantNSID       string
		wantMountTable string
	}{
		{HadoopConf{"fs.defaultFS": "hdfs://nn:8020", "fs.default.name": "hdfs://old:8020"}, "nn:8020", ""},
		{HadoopConf{"fs.default.name": "hdfs://old:8020"}, "old:8020", ""},
		{HadoopConf{"fs.defaultFS": "viewfs://my-mt"}, "viewfs://my-mt", "my-mt"},
		{HadoopConf{"fs.defaultFS": "viewfs://mt/ignored"}, "viewfs://mt", "mt"},
		// An empty viewfs host resolves to the default mount table.
		{HadoopConf{"fs.defaultFS": "viewfs:///"}, "viewfs://default", "default"},
		{HadoopConf{
			"fs.defaultFS":                          "viewfs:///",
			"fs.viewfs.mounttable.default.name.key": "cluster",
		}, "viewfs://cluster", "cluster"},
		{HadoopConf{"fs.defaultFS": "file:///tmp"}, "", ""},
		{HadoopConf{}, "", ""},
	}
	for _, c := range cases {
		nsid, mountTable := c.conf.DefaultFS()
		if nsid != c.wantNSID || mountTable != c.wantMountTable {
			t.Errorf("DefaultFS() = (%q, %q), want (%q, %q)", nsid, mountTable, c.wantNSID, c.wantMountTable)
		}
	}
}

func TestDefaultViewfsMountTable(t *testing.T) {
	if got := (HadoopConf{}).DefaultViewfsMountTable(); got != "default" {
		t.Errorf("DefaultViewfsMountTable() = %q, want default", got)
	}

	conf := HadoopConf{"fs.viewfs.mounttable.default.name.key": "cluster"}
	if got := conf.DefaultViewfsMountTable(); got != "cluster" {
		t.Errorf("DefaultViewfsMountTable() = %q, want cluster", got)
	}
}

func TestHomeDirs(t *testing.T) {
	if got := (HadoopConf{}).HomeDir("mt", "bob"); got != "/user/bob" {
		t.Errorf("HomeDir viewfs default = %q, want /user/bob", got)
	}
	if got := (HadoopConf{"fs.viewfs.mounttable.mt.homedir": "/home"}).HomeDir("mt", "bob"); got != "/home/bob" {
		t.Errorf("HomeDir viewfs = %q, want /home/bob", got)
	}
	if got := (HadoopConf{"fs.viewfs.mounttable.mt.homedir": "/"}).HomeDir("mt", "bob"); got != "/bob" {
		t.Errorf("HomeDir viewfs with / prefix = %q, want /bob", got)
	}
}

func TestViewfsReparseFilename(t *testing.T) {
	conf := HadoopConf{
		"fs.viewfs.mounttable.mt.link./user":      "hdfs://nn/user2",
		"fs.viewfs.mounttable.mt.link./user/foo":  "hdfs://nn2/bar",
		"fs.viewfs.mounttable.mt.link./data":      "hdfs://nn",
		"fs.viewfs.mounttable.mt.link./dir":       "hdfs://nn/x",
		"fs.viewfs.mounttable.mt.linkFallback":    "hdfs://fb",
		"fs.viewfs.mounttable.mt2.linkFallback":   "hdfs://fb2",
		"fs.viewfs.mounttable.mt3.linkFallback":   "hdfs://fb3/base",
		"fs.viewfs.mounttable.bad.linkFallback":   "hdfs://",
		"fs.viewfs.mounttable.default.link./home": "hdfs://dn/h",
		"fs.viewfs.mounttable.ts.link./user/":     "hdfs://nst/userT",
		"fs.viewfs.mounttable.et.link./":          "hdfs://rootns",
		"fs.viewfs.mounttable.et.linkFallback":    "hdfs://fbe/base",
	}

	cases := []struct {
		mountTable string
		path       string
		wantNSID   string
		wantPath   string
		wantOK     bool
	}{
		// longest matching prefix wins
		{"mt", "/user/foo/y", "nn2", "/bar/y", true},
		{"mt", "/user/sub", "nn", "/user2/sub", true},
		// exact link match (no postfix)
		{"mt", "/user", "nn", "/user2", true},
		// link target without a path
		{"mt", "/data/a", "nn", "/a", true},
		// "viewfs://<mt>" form is accepted
		{"viewfs://mt", "/user/sub", "nn", "/user2/sub", true},
		// empty mount table selects the default mount table
		{"", "/home/x", "dn", "/h/x", true},
		// no mount point and no fallback
		{"none", "/user/sub", "", "", false},
		// fallback keeps the full path
		{"mt2", "/other/file", "fb2", "/other/file", true},
		// fallback target path is used as the chroot prefix
		{"mt3", "/other/file", "fb3", "/base/other/file", true},
		// unusable fallback (no host)
		{"bad", "/other", "", "", false},
		// special characters are preserved verbatim
		{"mt", "/dir/part-?????.parquet", "nn", "/x/part-?????.parquet", true},
		{"mt", "/dir/100%done#1.txt", "nn", "/x/100%done#1.txt", true},
		{"mt", "/dir/a?b#c%d", "nn", "/x/a?b#c%d", true},
		// duplicate slashes, "." and ".." are normalized before matching
		{"ts", "//user//x", "nst", "/userT/x", true},
		{"ts", "/user/./x", "nst", "/userT/x", true},
		// ".." is kept for mount matching, then resolved by the target FS
		{"ts", "/user/../user/x", "nst", "/user/x", true},
		{"ts", "/user/../nope", "nst", "/nope", true},
		// mount entry written with a trailing slash is accepted
		{"ts", "/user/x", "nst", "/userT/x", true},
		// an empty path is not the same as an explicit root path: it must not
		// accidentally match a "link./" entry
		{"et", "", "fbe", "/base", true},
		{"ts", "", "", "", false},
		{"et", "/", "rootns", "/", true},
	}

	for _, c := range cases {
		nsid, path, ok := conf.ViewfsReparseFilename(c.mountTable, c.path)
		if nsid != c.wantNSID || path != c.wantPath || ok != c.wantOK {
			t.Errorf("ViewfsReparseFilename(%q, %q) = (%q, %q, %v), want (%q, %q, %v)",
				c.mountTable, c.path, nsid, path, ok, c.wantNSID, c.wantPath, c.wantOK)
		}
	}
}
