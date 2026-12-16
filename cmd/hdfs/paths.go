package main

import (
	"errors"
	"fmt"
	"os"
	"path"
	"strings"

	"github.com/colinmarc/hdfs/v2"
	"github.com/colinmarc/hdfs/v2/hadoopconf"
)

var (
	errMultipleNamenodeUrls = errors.New("Multiple namenode URLs specified")
)

func userDir(client *hdfs.Client) string {
	conf, _ := loadHadoopConf()
	_, mountTable := conf.DefaultFS()
	home := cwd(conf, mountTable, client.User())

	// The client talks to the target filesystem, so with viewfs the home must
	// be mapped through the mount table (FS.getHomeDirectory semantics).
	if mountTable == "" {
		return home
	}
	if _, mapped, ok := conf.ViewfsReparseFilename(mountTable, home); ok {
		return mapped
	}
	return home
}

// resolvePath converts a relative HDFS path into an absolute one under
// /user/<user>.
func resolvePath(client *hdfs.Client, p string) string {
	if !path.IsAbs(p) {
		return path.Join(userDir(client), p)
	}
	return p
}

// normalizePaths resolves the filesystem for each path and cleans path
// components without mangling glob characters ('?', '[', '*') or literal '#',
// '%', ':'. For viewfs paths (including a viewfs default filesystem) it maps
// the path through the mount table and returns the target nameservice id.
// If paths resolve to differing namenodes it returns errMultipleNamenodeUrls.
func normalizePaths(paths []string) ([]string, string, error) {
	conf, err := loadHadoopConf()
	if err != nil {
		return nil, "", err
	}
	return normalizePathsWithConf(conf, paths, "")
}

// cwd returns the working directory used when a path is empty: the home
// directory of the default filesystem. user may be a full principal
// ("user/host@REALM"); it is shortened here, like getShortUserName().
func cwd(conf hadoopconf.HadoopConf, mountTable, user string) string {
	user, _, _ = strings.Cut(user, "@")
	user, _, _ = strings.Cut(user, "/")
	return conf.HomeDir(mountTable, user)
}

// normalizePathsWithConf resolves the filesystem for each path. user is the
// (unshortened) effective user used to expand relative paths against the
// working directory; when empty it is resolved lazily with getUser().
func normalizePathsWithConf(conf hadoopconf.HadoopConf, paths []string, user string) ([]string, string, error) {
	namenode := ""
	cleanPaths := make([]string, 0, len(paths))
	_, defMountTable := conf.DefaultFS()

	for _, rawurl := range paths {
		scheme, host, p := splitHDFSURL(rawurl)

		// A viewfs path, explicit (host) or via the default mount table;
		// empty/relative paths are expanded against the working directory.
		if strings.EqualFold(scheme, "viewfs") || (scheme == "" && defMountTable != "") {
			mountTable := host
			if mountTable == "" {
				mountTable = defMountTable
			}
			if !path.IsAbs(p) {
				// The injected user (tests) wins; otherwise resolve it once.
				if user == "" {
					var err error
					user, err = getUser()
					if err != nil {
						return nil, "", err
					}
				}
				p = path.Join(cwd(conf, mountTable, user), p)
			}

			nsid, mapped, ok := conf.ViewfsReparseFilename(mountTable, p)
			if !ok {
				return nil, "", fmt.Errorf("no mount point for %q in viewfs mount table %q", p, mountTable)
			}
			if namenode != "" && namenode != nsid {
				return nil, "", errMultipleNamenodeUrls
			}

			namenode = nsid
			cleanPaths = append(cleanPaths, path.Clean(mapped))
			continue
		}

		// hdfs, or a path without a scheme: resolve the host, keep the path.
		if host != "" {
			if namenode != "" && namenode != host {
				return nil, "", errMultipleNamenodeUrls
			}
			namenode = host
		}
		cleanPaths = append(cleanPaths, path.Clean(p))
	}

	return cleanPaths, namenode, nil
}

// splitHDFSURL splits a URI like "hdfs://nn:9000/dir/file?glob" into scheme,
// authority (host[:port]) and path without invoking net/url.Parse, which would
// strip '?' queries, '#' fragments, or reject literal '%' characters in HDFS
// paths and globs. A string without "scheme://" is returned as the path.
func splitHDFSURL(raw string) (scheme, host, p string) {
	idx := strings.Index(raw, "://")
	if idx <= 0 {
		return "", "", raw
	}

	// Verify scheme characters per RFC 3986 so a path like "a:b://c" isn't
	// mistaken for a URL.
	for i := 0; i < idx; i++ {
		c := raw[i]
		isAlpha := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')
		isDigit := c >= '0' && c <= '9'
		if i == 0 && !isAlpha {
			return "", "", raw
		}
		if !isAlpha && !isDigit && c != '+' && c != '-' && c != '.' {
			return "", "", raw
		}
	}

	rest := raw[idx+3:]
	slash := strings.IndexByte(rest, '/')
	if slash < 0 {
		// e.g. "hdfs://nn:9000" refers to the root directory "/"
		return raw[:idx], rest, "/"
	}
	return raw[:idx], rest[:slash], rest[slash:]
}

func getClientAndExpandedPaths(paths []string) ([]string, *hdfs.Client, error) {
	return getClientAndExpandedPathsOpt(paths, false)
}

// getClientAndExpandedPathsOpt is like getClientAndExpandedPaths but, when
// ignoreUnmatchedGlob is set, a glob that matches nothing is skipped instead of
// failing the whole command.
func getClientAndExpandedPathsOpt(paths []string, ignoreUnmatchedGlob bool) ([]string, *hdfs.Client, error) {
	paths, nn, err := normalizePaths(paths)
	if err != nil {
		return nil, nil, err
	}

	client, err := getClient(nn)
	if err != nil {
		return nil, nil, err
	}

	expanded, err := expandPathsOpt(client, paths, ignoreUnmatchedGlob)
	if err != nil {
		return nil, nil, err
	}

	return expanded, client, nil
}

// hasGlob reports whether fragment contains an unescaped glob metacharacter
// ('*', '?', or '[').
func hasGlob(fragment string) bool {
	escaped := false
	for i := 0; i < len(fragment); i++ {
		if escaped {
			escaped = false
			continue
		}
		switch fragment[i] {
		case '\\':
			escaped = true
		case '*', '?', '[':
			return true
		}
	}
	return false
}

// expandGlobs recursively expands globs in a filepath. It assumes the paths
// are already cleaned and normalized (ie, absolute).
func expandGlobs(client *hdfs.Client, globbedPath string) ([]string, error) {
	parts := strings.Split(globbedPath, "/")[1:]
	var res []string
	var splitAt int

	for splitAt = range parts {
		if hasGlob(parts[splitAt]) {
			break
		}
	}

	var base, glob, next, remainder string
	base = "/" + path.Join(parts[:splitAt]...)
	glob = parts[splitAt]

	if len(parts) > splitAt+1 {
		next = parts[splitAt+1]
		remainder = path.Join(parts[splitAt+2:]...)
	}

	list, err := client.ReadDir(base)
	if os.IsNotExist(err) {
		// A glob can match a parent directory whose remaining path components
		// do not exist (for example, "/a/*/missing/*"). Hadoop skips those
		// branches rather than failing the whole expansion.
		return nil, nil
	} else if err != nil {
		return nil, err
	}

	moreGlobs := hasGlob(next) || hasGlob(remainder)
	for _, fi := range list {
		match, err := path.Match(glob, fi.Name())
		if err != nil {
			return nil, err
		}
		if !match {
			continue
		}

		newPath := path.Join(base, fi.Name(), next, remainder)
		if moreGlobs {
			if fi.IsDir() {
				children, err := expandGlobs(client, newPath)
				if err != nil {
					return nil, err
				}

				res = append(res, children...)
			}
		} else if next != "" {
			_, err := client.Stat(newPath)
			if os.IsNotExist(err) {
				continue
			} else if err != nil {
				return nil, err
			}

			res = append(res, newPath)
		} else {
			// Matched leaf directly from ReadDir(base); no extra Stat needed.
			res = append(res, newPath)
		}
	}

	return res, nil
}

func expandPaths(client *hdfs.Client, paths []string) ([]string, error) {
	return expandPathsOpt(client, paths, false)
}

// expandPathsOpt expands globs, optionally skipping globs that match nothing.
func expandPathsOpt(client *hdfs.Client, paths []string, ignoreUnmatchedGlob bool) ([]string, error) {
	var res []string
	home := userDir(client)

	for _, p := range paths {
		if !path.IsAbs(p) {
			p = path.Join(home, p)
		}

		if hasGlob(p) {
			expanded, err := expandGlobs(client, p)
			if err != nil {
				return nil, err
			} else if len(expanded) == 0 {
				if ignoreUnmatchedGlob {
					continue
				}
				// Fake a PathError for consistency.
				return nil, &os.PathError{"stat", p, os.ErrNotExist}
			}

			res = append(res, expanded...)
		} else {
			res = append(res, p)
		}
	}

	return res, nil
}
