package main

import "os"

// printMinimalConfig prints a slimmed Hadoop configuration containing only the
// keys the client reads to connect (namenodes/HA/viewfs, Kerberos, data-transfer
// protection, timeouts, trash). It lets callers cache a small but sufficient
// HADOOP_CONF_DIR for repeated invocations.
func printMinimalConfig() {
	conf, err := loadHadoopConf()
	if err != nil {
		fatal("Cannot load hadoop conf: ", err)
	}

	if err := conf.Minimal().MarshalXMLFile(os.Stdout); err != nil {
		fatal("Cannot marshal hadoop conf: ", err)
	}
}
