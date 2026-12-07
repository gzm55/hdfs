package hadoopconf

import "testing"

func FuzzParseXML(f *testing.F) {
	f.Add([]byte(`<configuration>
  <property>
    <name>fs.defaultFS</name>
    <value>hdfs://namenode1:8020</value>
  </property>
</configuration>`))
	f.Add([]byte(`<configuration>
  <property><name>fs.defaultFS</name><value>hdfs://ns1</value></property>
  <property><name>dfs.nameservices</name><value>ns1, ns2</value></property>
  <property><name>dfs.ha.namenodes.ns1</name><value>nn1, nn2</value></property>
  <property><name>dfs.namenode.rpc-address.ns1.nn1</name><value>host1:8020</value></property>
  <property><name>dfs.namenode.rpc-address.ns1.nn2</name><value>host2:8020</value></property>
</configuration>`))
	f.Add([]byte(`<configuration><property><name>   </name><value>ignored</value></property></configuration>`))
	f.Add([]byte(`<configuration><property><name>dfs.namenode.rpc-address</name><value>localhost:9000</value></property></configuration>`))
	f.Add([]byte(``))
	f.Add([]byte(`<configuration><unclosed>`))

	f.Fuzz(func(t *testing.T, data []byte) {
		conf, err := parseXML(data)
		if err != nil {
			return
		}

		// Exercise namenode and nameservice resolution against arbitrary parsed config.
		_ = conf.Namenodes()
		for _, ns := range conf.nameservices() {
			_ = conf.NamenodesForNameservice(ns)
		}
	})
}
