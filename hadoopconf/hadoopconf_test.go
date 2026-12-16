package hadoopconf

import (
	"os"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestConfFallback(t *testing.T) {
	oldHome := os.Getenv("HADOOP_HOME")
	oldConfDir := os.Getenv("HADOOP_CONF_DIR")
	os.Setenv("HADOOP_HOME", "testdata") // This will resolve to testdata/conf.
	os.Setenv("HADOOP_CONF_DIR", "testdata/conf2")

	confNamenodes := []string{"namenode1:8020", "namenode2:8020"}
	conf2Namenodes := []string{"namenode3:8020"}

	conf, err := LoadFromEnvironment()
	assert.NoError(t, err)

	nns := conf.Namenodes()
	assert.NoError(t, err)
	assert.EqualValues(t, conf2Namenodes, nns, "loading via HADOOP_CONF_DIR (testdata/conf2)")

	os.Unsetenv("HADOOP_CONF_DIR")

	conf, err = LoadFromEnvironment()
	assert.NoError(t, err)

	nns = conf.Namenodes()
	assert.NoError(t, err)
	assert.EqualValues(t, confNamenodes, nns, "loading via HADOOP_HOME (testdata/conf)")

	os.Setenv("HADOOP_HOME", oldHome)
	os.Setenv("HADOOP_CONF_DIR", oldConfDir)
}

func TestNamenodesNameservice(t *testing.T) {
	conf, err := Load("testdata/conf")
	require.NoError(t, err)

	// fs.defaultFS points at the HA nameservice 'mycluster', so Namenodes
	// resolves it through dfs.ha.namenodes and the per-namenode addresses.
	assert.Equal(t, []string{"namenode1:8020", "namenode2:8020"}, conf.Namenodes())
}

func TestNamenodesFederatedIsolation(t *testing.T) {
	conf, err := Load("testdata/conf3")
	require.NoError(t, err)

	// fs.defaultFS points at ns1. Namenodes must not return namenodes from
	// other nameservices in the same federated configuration, or a lookup that
	// fails on ns1 could fail over to an unrelated nameservice.
	assert.Equal(t, []string{"namenode1:8020", "namenode2:8020"}, conf.Namenodes())
}

func TestNamenodesForNameservice(t *testing.T) {
	conf, err := Load("testdata/conf3")
	require.NoError(t, err)

	// HA nameservice: addresses come from dfs.namenode.rpc-address.<ns>.<nnid>.
	assert.Equal(t, []string{"namenode1:8020", "namenode2:8020"},
		conf.NamenodesForNameservice("ns1"))

	// Non-HA federated nameservice: a single address in
	// dfs.namenode.rpc-address.<ns>.
	assert.Equal(t, []string{"namenode4:8020"},
		conf.NamenodesForNameservice("ns2"))

	// Nameservices not listed in dfs.nameservices are not resolvable, even if
	// rpc addresses for them happen to be present.
	assert.Nil(t, conf.NamenodesForNameservice("unknown"))
}

func TestNamenodesForNameserviceDirect(t *testing.T) {
	// Non-HA, single address.
	simple := HadoopConf{
		"dfs.nameservices":             "ns1",
		"dfs.namenode.rpc-address.ns1": "nn1:8020",
	}
	assert.Equal(t, []string{"nn1:8020"}, simple.NamenodesForNameservice("ns1"))

	// HA list with blank and unconfigured entries is filtered.
	ha := HadoopConf{
		"dfs.nameservices":                 "ns1",
		"dfs.ha.namenodes.ns1":             " nn1, ,nn2",
		"dfs.namenode.rpc-address.ns1.nn1": "nn1:8020",
		"dfs.namenode.rpc-address.ns1.nn2": "nn2:8020",
	}
	assert.Equal(t, []string{"nn1:8020", "nn2:8020"}, ha.NamenodesForNameservice("ns1"))

	// Java semantics: the HA list wins; a bare rpc-address.<ns> is ignored.
	mixed := HadoopConf{
		"dfs.nameservices":                 "ns1",
		"dfs.namenode.rpc-address.ns1":     "single:8020",
		"dfs.ha.namenodes.ns1":             "nn1",
		"dfs.namenode.rpc-address.ns1.nn1": "nn1:8020",
	}
	assert.Equal(t, []string{"nn1:8020"}, mixed.NamenodesForNameservice("ns1"))
}

func TestNamenodesForNameserviceUnknown(t *testing.T) {
	conf := HadoopConf{
		"dfs.ha.namenodes.ns1":             "nn1",
		"dfs.namenode.rpc-address.ns1.nn1": "namenode1:8020",
		"dfs.namenode.rpc-address.ns2":     "namenode2:8020",
	}

	assert.Nil(t, conf.NamenodesForNameservice("ns1"))
	assert.Nil(t, conf.NamenodesForNameservice("ns2"))
}

func TestNamenodesForNameserviceWithoutAddresses(t *testing.T) {
	conf := HadoopConf{
		"dfs.nameservices":     "ns1",
		"dfs.ha.namenodes.ns1": "nn1,nn2",
	}

	assert.Nil(t, conf.NamenodesForNameservice("ns1"))
}

func TestNamenodesNameserviceWithoutAddresses(t *testing.T) {
	conf := HadoopConf{
		"fs.defaultFS":     "hdfs://ns1",
		"dfs.nameservices": "ns1",
	}

	// A declared nameservice is never treated as a literal namenode host.
	assert.Nil(t, conf.Namenodes())
}

func TestNamenodesDirectAddress(t *testing.T) {
	conf, err := Load("testdata/conf2")
	require.NoError(t, err)

	// fs.defaultFS is a namenode address rather than a nameservice.
	assert.Equal(t, []string{"namenode3:8020"}, conf.Namenodes())
}

func TestNamenodesDeprecatedDefaultName(t *testing.T) {
	conf := HadoopConf{
		"fs.default.name": "hdfs://namenode5:8020",
	}

	assert.Equal(t, []string{"namenode5:8020"}, conf.Namenodes())
}

func TestNamenodesFallbackToRPCAddress(t *testing.T) {
	conf := HadoopConf{
		"dfs.namenode.rpc-address": "namenode6:8020",
	}

	// With no default filesystem there is a single, non-HA namenode.
	assert.Equal(t, []string{"namenode6:8020"}, conf.Namenodes())
}

func TestNamenodesEmpty(t *testing.T) {
	assert.Nil(t, HadoopConf{}.Namenodes())
}

func TestNamenodesDeduped(t *testing.T) {
	conf := HadoopConf{
		"fs.defaultFS":                     "hdfs://ns1",
		"dfs.nameservices":                 "ns1",
		"dfs.ha.namenodes.ns1":             "nn1,nn2",
		"dfs.namenode.rpc-address.ns1.nn1": "namenode1:8020",
		"dfs.namenode.rpc-address.ns1.nn2": "namenode1:8020",
	}

	assert.Equal(t, []string{"namenode1:8020"}, conf.Namenodes())
}

func TestNamenodesIgnoresNonHDFSSchemes(t *testing.T) {
	assert.Nil(t, HadoopConf{"fs.defaultFS": "s3a://mybucket"}.Namenodes())
	assert.Nil(t, HadoopConf{"fs.defaultFS": "viewfs://cluster"}.Namenodes())
	assert.Equal(t, []string{"nn1:8020"}, HadoopConf{"fs.defaultFS": "HDFS://nn1:8020"}.Namenodes())
}

func TestLoadFileTrimsWhitespaceAndLoadReturnsNilOnError(t *testing.T) {
	dir := t.TempDir()
	core := `<configuration>
  <property>
    <name>  fs.defaultFS  </name>
    <value>
      hdfs://nn1:8020
    </value>
  </property>
</configuration>`
	err := os.WriteFile(dir+"/core-site.xml", []byte(core), 0644)
	require.NoError(t, err)

	conf, err := Load(dir)
	require.NoError(t, err)
	assert.Equal(t, "hdfs://nn1:8020", conf["fs.defaultFS"])
	assert.Equal(t, []string{"nn1:8020"}, conf.Namenodes())

	// Adding malformed hdfs-site.xml must make Load return nil, err.
	err = os.WriteFile(dir+"/hdfs-site.xml", []byte("<configuration><broken"), 0644)
	require.NoError(t, err)

	conf, err = Load(dir)
	assert.Error(t, err)
	assert.Nil(t, conf)
}
