// Package hadoopconf provides utilities for reading and parsing Hadoop's xml
// configuration files.
package hadoopconf

import (
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
)

type property struct {
	Name  string `xml:"name"`
	Value string `xml:"value"`
}

type propertyList struct {
	Property []property `xml:"property"`
}

var confFiles = []string{"core-site.xml", "hdfs-site.xml", "mapred-site.xml"}

// defaultConfDir is where the Hadoop packages shipped by most Linux
// distributions (and by Cloudera and Ambari) install their configuration.
const defaultConfDir = "/etc/hadoop/conf"

// HadoopConf represents a map of all the key value configutation
// pairs found in a user's hadoop configuration files.
type HadoopConf map[string]string

// LoadFromEnvironment tries to locate the Hadoop configuration files based on
// the environment, and returns a HadoopConf object representing the parsed
// configuration.
//
// Directories are searched in this order:
//
//   - $HADOOP_CONF_DIR
//   - $HADOOP_HOME/etc/hadoop (the layout used by Hadoop 2.x and later)
//   - $HADOOP_HOME/conf (the older Hadoop 1.x and CDH 5 layout)
//   - /etc/hadoop/conf (the location used by most Linux packages), on
//     non-Windows systems
//
// If no configuration can be found, it returns a nil map. If the configuration
// files exist but there was an error opening or parsing them, that is returned
// as well.
func LoadFromEnvironment() (HadoopConf, error) {
	for _, dir := range confDirs() {
		if conf, err := Load(dir); conf != nil || err != nil {
			return conf, err
		}
	}

	return nil, nil
}

// confDirs returns the candidate configuration directories, in priority order.
func confDirs() []string {
	var dirs []string

	if dir := os.Getenv("HADOOP_CONF_DIR"); dir != "" {
		dirs = append(dirs, dir)
	}

	if home := os.Getenv("HADOOP_HOME"); home != "" {
		dirs = append(dirs, filepath.Join(home, "etc", "hadoop"))
		dirs = append(dirs, filepath.Join(home, "conf"))
	}

	if runtime.GOOS != "windows" {
		dirs = append(dirs, defaultConfDir)
	}

	return dirs
}

// Load returns a HadoopConf object representing configuration from the
// specified path. It will parse core-site.xml, hdfs-site.xml, and
// mapred-site.xml.
//
// If no configuration files could be found, Load returns a nil map. If the
// configuration files exist but there was an error opening or parsing them,
// that is returned as well.
func Load(path string) (HadoopConf, error) {
	var conf HadoopConf

	for _, file := range confFiles {
		fileConf, err := LoadFile(filepath.Join(path, file))
		if err != nil {
			return nil, err
		} else if fileConf == nil {
			continue
		}

		if conf == nil {
			conf = make(HadoopConf)
		}

		for name, value := range fileConf {
			conf[name] = value
		}
	}

	return conf, nil
}

// LoadFile reads a single Hadoop XML configuration file (for example the
// file passed to Hadoop's -conf option) and returns its properties.
//
// If the file does not exist, LoadFile returns a nil map and a nil error.
func LoadFile(path string) (HadoopConf, error) {
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	} else if err != nil {
		return nil, err
	}

	conf, err := parseXML(data)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}

	return conf, nil
}

func parseXML(data []byte) (HadoopConf, error) {
	pList := propertyList{}
	if err := xml.Unmarshal(data, &pList); err != nil {
		return nil, err
	}

	conf := make(HadoopConf, len(pList.Property))
	for _, prop := range pList.Property {
		name := strings.TrimSpace(prop.Name)
		if name == "" {
			continue
		}
		conf[name] = strings.TrimSpace(prop.Value)
	}

	return conf, nil
}

// minimalExactKeys are the config keys the HDFS client reads directly and that
// must be preserved when emitting a minimal configuration.
var minimalExactKeys = map[string]struct{}{
	"fs.defaultFS":                               {},
	"fs.default.name":                            {},
	"hadoop.security.authentication":             {},
	"dfs.nameservices":                           {},
	"dfs.namenode.kerberos.principal":            {},
	"dfs.data.transfer.protection":               {},
	"dfs.encrypt.data.transfer":                  {},
	"dfs.client.use.datanode.hostname":           {},
	"dfs.client.socket-timeout":                  {},
	"dfs.namenode.rpc-address":                   {},
	"fs.trash.interval":                          {},
	"hadoop.shell.safely.delete.limit.num.files": {},
}

// minimalPrefixes are config key prefixes the client reads dynamically, such as
// HA nameservice entries and viewfs mount tables.
var minimalPrefixes = []string{
	"dfs.namenode.rpc-address.",
	"dfs.ha.namenodes.",
	"fs.viewfs.mounttable.",
}

// isMinimalKey reports whether key is needed to configure the client and thus
// should be kept by Minimal.
func isMinimalKey(key string) bool {
	if _, ok := minimalExactKeys[key]; ok {
		return true
	}
	for _, prefix := range minimalPrefixes {
		if strings.HasPrefix(key, prefix) {
			return true
		}
	}
	return false
}

// Minimal returns a copy of conf with only the keys the client needs to connect:
// namenodes (incl. HA and viewfs mounts), Kerberos, data-transfer protection,
// client timeouts, and trash settings. It backs the `hdfs print-minimal-config`
// command, which caches a small but sufficient configuration.
//
// When the client starts reading a new configuration key, add it to
// minimalExactKeys or minimalPrefixes; TestMinimalCoversSourceConfReads fails
// otherwise.
func (conf HadoopConf) Minimal() HadoopConf {
	out := make(HadoopConf)
	for key, value := range conf {
		if isMinimalKey(key) {
			out[key] = value
		}
	}

	return out
}

// MarshalXMLFile encodes the configuration as a Hadoop-style XML document with
// a <configuration> root element.
func (conf HadoopConf) MarshalXMLFile(w io.Writer) error {
	keys := make([]string, 0, len(conf))
	for key := range conf {
		keys = append(keys, key)
	}
	sort.Strings(keys)

	pList := propertyList{Property: make([]property, 0, len(keys))}
	for _, key := range keys {
		pList.Property = append(pList.Property, property{Name: key, Value: conf[key]})
	}

	if _, err := io.WriteString(w, `<?xml version="1.0" encoding="UTF-8" standalone="no"?>`); err != nil {
		return err
	}

	enc := xml.NewEncoder(w)
	if err := enc.Encode(pList); err != nil {
		return err
	}

	return enc.Flush()
}

// MarshalXML renders the property list with a <configuration> root element,
// which is what Hadoop configuration files use (the default encoder would emit
// a <propertyList> root).
func (p propertyList) MarshalXML(enc *xml.Encoder, start xml.StartElement) error {
	start.Name.Local = "configuration"
	if err := enc.EncodeToken(start); err != nil {
		return err
	}

	if err := enc.EncodeToken(xml.CharData("\n")); err != nil {
		return err
	}

	for _, prop := range p.Property {
		if err := enc.Encode(prop); err != nil {
			return err
		}
		if err := enc.EncodeToken(xml.CharData("\n")); err != nil {
			return err
		}
	}

	return enc.EncodeToken(start.End())
}

// Namenodes returns the namenode hosts for the default filesystem. The
// returned slice will be sorted and deduped.
//
// The filesystem is determined by fs.defaultFS (or the deprecated
// fs.default.name). If it names a nameservice declared in dfs.nameservices,
// the namenodes backing that nameservice are returned, as resolved by
// NamenodesForNameservice; namenodes belonging to other nameservices in the
// same federated configuration are never included. If the property points
// directly at a namenode address, that address is returned. If no default
// filesystem is configured, the address in dfs.namenode.rpc-address is
// returned when present.
//
// If no namenode addresses can be found, Namenodes returns a nil slice.
func (conf HadoopConf) Namenodes() []string {
	fs := conf["fs.defaultFS"]
	if fs == "" {
		fs = conf["fs.default.name"]
	}

	if fs != "" {
		if u, err := url.Parse(fs); err == nil && u.Host != "" && (u.Scheme == "" || strings.EqualFold(u.Scheme, "hdfs")) {
			for _, ns := range conf.nameservices() {
				if ns == u.Host {
					// u.Host is a nameservice, not a namenode; do not fall
					// back to returning it as an address.
					return conf.NamenodesForNameservice(ns)
				}
			}

			return []string{u.Host}
		}
	}

	if nn, ok := conf["dfs.namenode.rpc-address"]; ok && nn != "" {
		return []string{nn}
	}

	return nil
}

// NamenodesForNameservice returns the namenode hosts backing the given
// nameservice, which must be declared in dfs.nameservices. The returned slice
// will be sorted and deduped.
//
// HA nameservices list their namenodes in dfs.ha.namenodes.<ns>, with an
// address for each in dfs.namenode.rpc-address.<ns>.<nnid>. Non-HA federated
// nameservices have a single address in dfs.namenode.rpc-address.<ns>.
//
// If the nameservice is not declared or has no addresses, it returns a nil
// slice.
func (conf HadoopConf) NamenodesForNameservice(ns string) []string {
	found := false
	for _, configured := range conf.nameservices() {
		if configured == ns {
			found = true
			break
		}
	}

	if !found {
		return nil
	}

	var nns []string
	if nnids := strings.TrimSpace(conf["dfs.ha.namenodes."+ns]); nnids != "" {
		for _, nnid := range strings.Split(nnids, ",") {
			nnid = strings.TrimSpace(nnid)
			if nnid == "" {
				continue
			}
			addr, ok := conf["dfs.namenode.rpc-address."+ns+"."+nnid]
			if ok && addr != "" {
				nns = append(nns, addr)
			}
		}
	} else if addr, ok := conf["dfs.namenode.rpc-address."+ns]; ok && addr != "" {
		nns = append(nns, addr)
	}

	return dedupeSorted(nns)
}

// nameservices returns the nameservices declared in dfs.nameservices.
func (conf HadoopConf) nameservices() []string {
	var nss []string
	for _, ns := range strings.Split(conf["dfs.nameservices"], ",") {
		if ns = strings.TrimSpace(ns); ns != "" {
			nss = append(nss, ns)
		}
	}

	return nss
}

// dedupeSorted returns the sorted, deduped, non-empty values in addrs, or nil
// if there are none.
func dedupeSorted(addrs []string) []string {
	seen := make(map[string]bool, len(addrs))
	unique := make([]string, 0, len(addrs))

	for _, addr := range addrs {
		if addr == "" || seen[addr] {
			continue
		}

		seen[addr] = true
		unique = append(unique, addr)
	}

	if len(unique) == 0 {
		return nil
	}

	sort.Strings(unique)
	return unique
}
