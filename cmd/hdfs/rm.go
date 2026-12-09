package main

import (
	"errors"
	"fmt"
	"os"
	"path"

	"github.com/colinmarc/hdfs/v2"
)

type rmOptions struct {
	skipTrash     bool
	safely        bool
	preserveDirTs bool
}

func rm(paths []string, recursive bool, force bool, opts rmOptions) {
	expanded, client, err := getClientAndExpandedPaths(paths)
	if err != nil {
		fatal(err)
	}

	conf, err := loadHadoopConf()
	if err != nil {
		fatal(err)
	}

	var trash *trashPolicy
	if !opts.skipTrash {
		// Hadoop consults the namenode's fs.trash.interval before moving
		// anything to the trash, and fails rm when that RPC fails.
		trash, err = newTrashPolicy(client, conf, true)
		if err != nil {
			fatal(err)
		}
	}

	for _, p := range expanded {
		info, err := client.Stat(p)
		if err != nil {
			if force && os.IsNotExist(err) {
				continue
			}

			if pathErr, ok := err.(*os.PathError); ok {
				pathErr.Op = "remove"
			}

			fmt.Fprintln(os.Stderr, err)
			status = 1
			continue
		}

		if !recursive && info.IsDir() {
			fmt.Fprintln(os.Stderr, &os.PathError{"remove", p, errors.New("file is a directory")})
			status = 1
			continue
		}

		var dir string
		var dirStat os.FileInfo
		if opts.preserveDirTs {
			// save the parent stat so we can restore its mtime/atime
			dir = path.Dir(p)
			if dir == p {
				// p is the root dir; nothing to preserve
				dirStat = nil
			} else {
				dirStat, err = client.Stat(dir)
				if err != nil || !dirStat.IsDir() {
					fmt.Fprintln(os.Stderr, &os.PathError{Op: "remove", Path: p,
						Err: errors.New("base dir does not exist or is not a directory")})
					dirStat = nil
				}
			}
		}

		if trash != nil {
			moved, err := trash.moveToTrash(p)
			if err != nil {
				fmt.Fprintln(os.Stderr, &os.PathError{"remove", p,
					fmt.Errorf("%s. Consider using -skipTrash option", err)})
				status = 1
				continue
			}

			if moved {
				if dirStat != nil {
					hfi := dirStat.(*hdfs.FileInfo)
					if err := client.Chtimes(dir, hfi.AccessTime(), hfi.ModTime()); err != nil {
						fmt.Fprintln(os.Stderr, &os.PathError{Op: "remove", Path: p,
							Err: errors.New("fail to restore timestamps of base dir")})
					}
				}
				continue
			}
		}

		if opts.safely && !canBeSafelyDeleted(client, conf, p) {
			continue
		}

		err = client.RemoveAll(p)
		if err != nil {
			fatal(err)
		}

		fmt.Printf("Deleted %s\n", p)

		if dirStat != nil {
			hfi := dirStat.(*hdfs.FileInfo)
			if err := client.Chtimes(dir, hfi.AccessTime(), hfi.ModTime()); err != nil {
				fmt.Fprintln(os.Stderr, &os.PathError{Op: "remove", Path: p,
					Err: errors.New("fail to restore timestamps of base dir")})
			}
		}
	}
}
