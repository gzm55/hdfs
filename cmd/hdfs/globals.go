package main

import (
	"errors"
	"fmt"
	"os"
	"sort"
	"strings"
	"sync"

	"github.com/colinmarc/hdfs/v2"
	"github.com/colinmarc/hdfs/v2/hadoopconf"
)

var (
	confOnce      sync.Once
	cachedConf    hadoopconf.HadoopConf
	cachedConfErr error

	tokenOnce      sync.Once
	cachedToken    *hdfs.Token
	cachedTokenErr error

	// confOverrides holds values passed with Hadoop's -D option.
	confOverrides = make(hadoopconf.HadoopConf)
	// confFiles holds extra XML resources passed with -conf, in order.
	confFiles []string
	// tokenCacheFile holds the delegation token file passed with -tokenCacheFile.
	tokenCacheFile string
)

// extractGlobalOptions removes Hadoop's generic options (-D, -fs, -conf)
// from args and records them. They may appear before or after the command,
// matching the way GenericOptionsParser is commonly used, stopping at "--".
func extractGlobalOptions(args []string) ([]string, error) {
	out := make([]string, 0, len(args))

	for i := 0; i < len(args); i++ {
		arg := args[i]
		if arg == "--" {
			out = append(out, args[i:]...)
			break
		}
		switch {
		case arg == "-D":
			if i+1 >= len(args) {
				return nil, errors.New("-D requires a key=value argument")
			}
			i++
			if err := setConfOverride(args[i]); err != nil {
				return nil, err
			}
		case strings.HasPrefix(arg, "-D") && len(arg) > 2:
			if err := setConfOverride(arg[2:]); err != nil {
				return nil, err
			}
		case arg == "-fs" || arg == "--fs":
			if i+1 >= len(args) {
				return nil, errors.New("-fs requires a filesystem URI")
			}
			i++
			confOverrides["fs.defaultFS"] = args[i]
		case strings.HasPrefix(arg, "-fs="):
			confOverrides["fs.defaultFS"] = arg[len("-fs="):]
		case strings.HasPrefix(arg, "--fs="):
			confOverrides["fs.defaultFS"] = arg[len("--fs="):]
		case arg == "-conf" || arg == "--conf":
			if i+1 >= len(args) {
				return nil, errors.New("-conf requires a file argument")
			}
			i++
			confFiles = append(confFiles, args[i])
		case strings.HasPrefix(arg, "-conf="):
			confFiles = append(confFiles, arg[len("-conf="):])
		case strings.HasPrefix(arg, "--conf="):
			confFiles = append(confFiles, arg[len("--conf="):])
		case arg == "-tokenCacheFile" || arg == "--tokenCacheFile":
			if i+1 >= len(args) {
				return nil, errors.New("-tokenCacheFile requires a file argument")
			}
			i++
			tokenCacheFile = args[i]
		case strings.HasPrefix(arg, "-tokenCacheFile="):
			tokenCacheFile = arg[len("-tokenCacheFile="):]
		case strings.HasPrefix(arg, "--tokenCacheFile="):
			tokenCacheFile = arg[len("--tokenCacheFile="):]
		default:
			out = append(out, arg)
		}
	}

	return out, nil
}

func setConfOverride(property string) error {
	key, value, ok := strings.Cut(property, "=")
	if !ok || key == "" {
		return fmt.Errorf("invalid -D option %q: expected key=value", property)
	}

	confOverrides[key] = value
	return nil
}

// loadHadoopConf loads the effective Hadoop configuration, caching the result
// for the lifetime of the process.
func loadHadoopConf() (hadoopconf.HadoopConf, error) {
	confOnce.Do(func() {
		cachedConf, cachedConfErr = doLoadHadoopConf()
	})
	return cachedConf, cachedConfErr
}

// getDelegationToken loads the delegation token from -tokenCacheFile or
// HADOOP_TOKEN_FILE_LOCATION, caching the result for the lifetime of the
// process.
func getDelegationToken() (*hdfs.Token, error) {
	tokenOnce.Do(func() {
		path := tokenCacheFile
		if path == "" {
			path = os.Getenv("HADOOP_TOKEN_FILE_LOCATION")
		}
		if path == "" {
			return
		}

		cachedToken, cachedTokenErr = hdfs.LoadDelegationTokenFile(path)
		if cachedTokenErr != nil {
			cachedTokenErr = fmt.Errorf("Problem loading delegation token file %q: %s", path, cachedTokenErr)
		}
	})
	return cachedToken, cachedTokenErr
}

// doLoadHadoopConf builds the effective configuration: environment, then
// -conf files, then -D overrides.
func doLoadHadoopConf() (hadoopconf.HadoopConf, error) {
	conf, err := hadoopconf.LoadFromEnvironment()
	if err != nil {
		return nil, err
	}

	for _, cf := range confFiles {
		fileConf, err := hadoopconf.LoadFile(cf)
		if err != nil {
			return nil, err
		} else if fileConf == nil {
			return nil, fmt.Errorf("%s: configuration file not found", cf)
		}

		if conf == nil {
			conf = make(hadoopconf.HadoopConf)
		}
		for key, value := range fileConf {
			conf[key] = value
		}
	}

	if conf == nil && len(confOverrides) > 0 {
		conf = make(hadoopconf.HadoopConf)
	}
	for key, value := range confOverrides {
		conf[key] = value
	}

	return conf, nil
}

// globalOptionsKey returns a stable string used to isolate cached clients
// that were built with different -D/-conf/-fs/-tokenCacheFile settings.
func globalOptionsKey() string {
	keys := make([]string, 0, len(confOverrides))
	for key := range confOverrides {
		keys = append(keys, key)
	}
	sort.Strings(keys)

	var b strings.Builder
	b.WriteString(strings.Join(confFiles, "\x01"))
	b.WriteString("\x00")
	b.WriteString(tokenCacheFile)
	for _, key := range keys {
		b.WriteString("\x00")
		b.WriteString(key)
		b.WriteString("=")
		b.WriteString(confOverrides[key])
	}

	return b.String()
}
