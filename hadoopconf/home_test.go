package hadoopconf

import "testing"

func TestHdfsHomeDir(t *testing.T) {
	if got := (HadoopConf{}).HdfsHomeDir("bob"); got != "/user/bob" {
		t.Errorf("default = %q, want /user/bob", got)
	}
	if got := (HadoopConf{"dfs.user.home.dir.prefix": "/home"}).HdfsHomeDir("bob"); got != "/home/bob" {
		t.Errorf("prefix /home = %q, want /home/bob", got)
	}
}
