package main

import (
	"errors"
	"fmt"
	"os"
	"strconv"
	"time"

	"github.com/colinmarc/hdfs/v2"
)

// setrep changes the replication factor of the given paths. Directories are
// traversed recursively. With skipMissing set, non-existent paths (and globs
// that match nothing) are skipped and do not affect the exit status; other
// errors are still reported.
func setrep(args []string, recursive, wait, skipMissing bool) {
	if len(args) < 2 {
		fatalWithUsage()
	}

	replication, err := strconv.ParseUint(args[0], 10, 16)
	if err != nil {
		fatal("invalid replication factor:", args[0])
	}

	expanded, client, err := getClientAndExpandedPathsOpt(args[1:], skipMissing)
	if err != nil {
		fatal(err)
	}

	rep := uint16(replication)
	for _, p := range expanded {
		err := client.Walk(p, func(path string, fi os.FileInfo, walkErr error) error {
			if walkErr != nil {
				if skipMissing && errors.Is(walkErr, os.ErrNotExist) {
					return nil
				}
				return walkErr
			}
			if fi == nil || fi.IsDir() {
				return nil
			}

			hfi, ok := fi.(*hdfs.FileInfo)
			if !ok {
				return setrepFile(client, path, rep, wait, 0)
			}
			// Directories are traversed by Walk; symlinks and erasure-coded
			// files have no meaningful replication factor.
			if hfi.IsSymlink() || hfi.IsErasureCoded() {
				return nil
			}

			err := setrepFile(client, path, rep, wait, hfi.Replication())
			if err != nil && skipMissing {
				if errors.Is(err, os.ErrNotExist) {
					return nil
				}
				// A file that vanished after listing makes setReplication return
				// result=false (a generic error); re-check to tell it apart from
				// a real failure.
				if _, statErr := client.Stat(path); errors.Is(statErr, os.ErrNotExist) {
					return nil
				}
			}
			return err
		})
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			status = 1
		}
	}
}

func setrepFile(client *hdfs.Client, path string, replication uint16, wait bool, current int) error {
	if err := client.SetReplication(path, replication); err != nil {
		return err
	}

	fmt.Printf("Replication %d set: hdfs://%s%s\n", replication, client.NSID(), path)

	if !wait {
		return nil
	}

	fmt.Printf("Waiting for %s ...\n", path)
	if int(replication) < current {
		fmt.Println("WARNING: the waiting time may be long for DECREASING the number of replications.")
	}

	for {
		counts, err := client.BlockReplicaCounts(path)
		if err != nil {
			return err
		}

		done := true
		for _, count := range counts {
			if int(replication) >= current && count < int(replication) {
				done = false
				break
			}
			if int(replication) < current && count > int(replication) {
				done = false
				break
			}
		}

		if done {
			fmt.Println(" done")
			return nil
		}

		fmt.Print(".")
		time.Sleep(time.Second)
	}
}
