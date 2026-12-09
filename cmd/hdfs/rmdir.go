package main

import (
	"errors"
	"fmt"
	"os"
	"path"
	"syscall"

	"github.com/colinmarc/hdfs/v2"
)

func rmdir(args []string, ignoreNonEmpty, preserveDirTs bool) {
	if len(args) == 0 {
		fatalWithUsage()
	}

	expanded, client, err := getClientAndExpandedPaths(args)
	if err != nil {
		fatal(err)
	}

	for _, p := range expanded {
		info, err := client.Stat(p)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			status = 1
			continue
		}
		if !info.IsDir() {
			fmt.Fprintln(os.Stderr, &os.PathError{Op: "rmdir", Path: p, Err: errors.New("not a directory")})
			status = 1
			continue
		}

		var dir string
		var dirStat os.FileInfo
		if preserveDirTs {
			// save the parent stat so we can restore its mtime/atime
			dir = path.Dir(p)
			if dir == p {
				// p is the root dir; nothing to preserve
				dirStat = nil
			} else {
				dirStat, err = client.Stat(dir)
				if err != nil || !dirStat.IsDir() {
					fmt.Fprintln(os.Stderr, &os.PathError{Op: "rmdir", Path: p,
						Err: errors.New("base dir does not exist or is not a directory")})
					dirStat = nil
				}
			}
		}

		err = client.Remove(p)
		if err != nil {
			if ignoreNonEmpty && errors.Is(err, syscall.ENOTEMPTY) {
				continue
			}

			fmt.Fprintln(os.Stderr, err)
			status = 1
		} else if dirStat != nil {
			hfi := dirStat.(*hdfs.FileInfo)
			if err := client.Chtimes(dir, hfi.AccessTime(), hfi.ModTime()); err != nil {
				fmt.Fprintln(os.Stderr, &os.PathError{Op: "rmdir", Path: p,
					Err: errors.New("fail to restore timestamps of base dir")})
			}
		}
	}
}
