package main

import (
	"errors"
	"fmt"
	"os"
	"syscall"
)

func rmdir(args []string, ignoreNonEmpty bool) {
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

		err = client.Remove(p)
		if err != nil {
			if ignoreNonEmpty && errors.Is(err, syscall.ENOTEMPTY) {
				continue
			}

			fmt.Fprintln(os.Stderr, err)
			status = 1
		}
	}
}
