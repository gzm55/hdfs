package main

import (
	"errors"
	"fmt"
	"io"
	"os"
	"time"
)

// tail implements `hdfs tail`. With follow set, it prints the requested tail
// and then polls the file, emitting data appended after the command started.
func tail(paths []string, numLines, numBytes int64, follow bool, sleep time.Duration) {
	if numLines != -1 && numBytes != -1 {
		fatal("You can't specify both -n and -c.")
	} else if numLines == -1 && numBytes == -1 {
		numLines = 10
	}

	if follow && len(paths) != 1 {
		fatal("tail -f takes exactly one file")
	}

	if !follow {
		printSection(paths, numLines, numBytes, true)
		return
	}

	expanded, client, err := getClientAndExpandedPaths(paths)
	if err != nil {
		fatal(err)
	}
	if len(expanded) != 1 {
		fatal("tail -f takes exactly one file")
	}

	p := expanded[0]
	if sleep <= 0 {
		sleep = 5 * time.Second
	}

	file, err := client.Open(p)
	if err != nil {
		fatal(err)
	}
	if file.Stat().IsDir() {
		file.Close()
		fatal(&os.PathError{"open", p, errors.New("file is a directory")})
	}

	offset := file.Stat().Size()
	if numLines != -1 {
		tailLines(file, numLines)
	} else if numBytes > 0 {
		start := offset - numBytes
		if start < 0 {
			start = 0
		}
		if _, err := io.Copy(os.Stdout, io.NewSectionReader(file, start, numBytes)); err != nil {
			file.Close()
			fatal(err)
		}
	}
	if err := file.Close(); err != nil {
		fatal(err)
	}

	for {
		time.Sleep(sleep)

		info, err := client.Stat(p)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			status = 1
			return
		}

		size := info.Size()
		if size < offset {
			// The file was truncated; start over from the beginning.
			offset = 0
		}
		if size <= offset {
			continue
		}

		reader, err := client.Open(p)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			status = 1
			return
		}

		if _, err := reader.Seek(offset, io.SeekStart); err != nil {
			reader.Close()
			fmt.Fprintln(os.Stderr, err)
			status = 1
			return
		}

		n, err := io.CopyN(os.Stdout, reader, size-offset)
		reader.Close()
		offset += n
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			status = 1
			return
		}
	}
}
