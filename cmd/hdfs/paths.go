package main

import (
	"errors"
	"os"
	"path"
	"strings"

	"github.com/colinmarc/hdfs/v2"
)

var (
	errMultipleNamenodeUrls = errors.New("Multiple namenode URLs specified")
)

func userDir(client *hdfs.Client) string {
	// Kerberos principals are "user/host@REALM"; HDFS home directories use
	// the short user name, like UserGroupInformation.getShortUserName().
	user, _, _ := strings.Cut(client.User(), "@")
	user, _, _ = strings.Cut(user, "/")

	conf, _ := loadHadoopConf()
	return conf.HdfsHomeDir(user)
}

// resolvePath converts a relative HDFS path into an absolute one under
// /user/<user>.
func resolvePath(client *hdfs.Client, p string) string {
	if !path.IsAbs(p) {
		return path.Join(userDir(client), p)
	}
	return p
}

// normalizePaths parses the hosts out of HDFS URLs and cleans path components
// without mangling glob characters ('?', '[', '*') or literal '#', '%', ':'.
// If multiple HDFS urls with differing hosts are passed in, it returns an error.
func normalizePaths(paths []string) ([]string, string, error) {
	namenode := ""
	cleanPaths := make([]string, 0, len(paths))

	for _, rawurl := range paths {
		host, p := splitHDFSURL(rawurl)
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

// splitHDFSURL extracts the authority (host[:port]) and path from a URI like
// "hdfs://nn:9000/dir/file?glob" without invoking net/url.Parse, which would
// strip '?' queries, '#' fragments, or reject literal '%' characters in HDFS
// paths and globs.
func splitHDFSURL(raw string) (host, p string) {
	idx := strings.Index(raw, "://")
	if idx <= 0 {
		return "", raw
	}
	// Verify scheme characters per RFC 3986 so a path like "a:b://c" isn't
	// mistaken for a URL.
	for i := 0; i < idx; i++ {
		c := raw[i]
		isAlpha := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')
		isDigit := c >= '0' && c <= '9'
		if i == 0 && !isAlpha {
			return "", raw
		}
		if !isAlpha && !isDigit && c != '+' && c != '-' && c != '.' {
			return "", raw
		}
	}

	rest := raw[idx+3:]
	slash := strings.IndexByte(rest, '/')
	if slash < 0 {
		// e.g. "hdfs://nn:9000" refers to the root directory "/"
		return rest, "/"
	}
	return rest[:slash], rest[slash:]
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
