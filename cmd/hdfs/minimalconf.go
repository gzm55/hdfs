package main

import "os"

// printMinimalConfig prints the client-relevant subset of the Hadoop
// configuration, so callers can cache a small but sufficient HADOOP_CONF_DIR.
func printMinimalConfig(args []string) {
	if len(args) != 0 {
		fatalWithUsage()
	}

	conf, err := loadHadoopConf()
	if err != nil {
		fatal("Cannot load hadoop conf: ", err)
	}

	minimal := conf.Minimal()
	if len(minimal) == 0 {
		fatal("No Hadoop configuration found; set HADOOP_CONF_DIR or pass -conf/-D")
	}

	if err := minimal.MarshalXMLFile(os.Stdout); err != nil {
		fatal("Cannot marshal hadoop conf: ", err)
	}
}
