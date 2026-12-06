package main

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"

	"github.com/colinmarc/hdfs/v2"
)

const tailSearchSize int64 = 65536
const copyBufSize = 256 * 1024

func cat(paths []string, ignoreCrc bool) {
	if len(paths) == 0 {
		fatalWithUsage()
	}

	expanded, client, err := getClientAndExpandedPaths(paths)
	if err != nil {
		fatal(err)
	}

	buf := make([]byte, copyBufSize)
	for _, p := range expanded {
		file, err := client.OpenWithOptions(p, hdfs.FileReaderOptions{
			SkipChecksum: ignoreCrc,
		})
		if err != nil {
			fatal(err)
		}
		if file.Stat().IsDir() {
			file.Close()
			fatal(&os.PathError{"cat", p, errors.New("file is a directory")})
		}

		_, copyErr := io.CopyBuffer(os.Stdout, file, buf)
		closeErr := file.Close()
		if copyErr != nil {
			fatal(copyErr)
		}
		if closeErr != nil {
			fatal(closeErr)
		}
	}
}

func printSection(paths []string, numLines, numBytes int64, fromEnd bool) {
	if len(paths) == 0 {
		fatalWithUsage()
	}

	if numLines != -1 && numBytes != -1 {
		fatal("You can't specify both -n and -c.")
	} else if numLines == -1 && numBytes == -1 {
		numLines = 10
	}

	if numLines < -1 {
		fatal(fmt.Sprintf("invalid number of lines: %d", numLines))
	}
	if numBytes < -1 {
		fatal(fmt.Sprintf("invalid number of bytes: %d", numBytes))
	}

	expanded, client, err := getClientAndExpandedPaths(paths)
	if err != nil {
		fatal(err)
	}

	buf := make([]byte, copyBufSize)
	for _, p := range expanded {
		file, err := client.Open(p)
		if err != nil || file.Stat().IsDir() {
			if err == nil && file.Stat().IsDir() {
				file.Close()
				err = &os.PathError{"open", p, errors.New("file is a directory")}
			}

			fmt.Fprintln(os.Stderr, err)
			status = 1
			continue
		}

		if len(expanded) > 1 {
			fmt.Fprintf(os.Stderr, "%s:\n", file.Name())
		}

		if numLines != -1 {
			if fromEnd {
				tailLines(file, numLines)
			} else {
				headLines(file, numLines)
			}
		} else if numBytes > 0 {
			var offset int64
			if fromEnd {
				offset = file.Stat().Size() - numBytes
				if offset < 0 {
					offset = 0
				}
			}

			reader := io.NewSectionReader(file, offset, numBytes)
			if _, err := io.CopyBuffer(os.Stdout, reader, buf); err != nil {
				file.Close()
				fatal(err)
			}
		}

		if err := file.Close(); err != nil {
			fatal(err)
		}
	}
}

func headLines(file *hdfs.FileReader, numLines int64) {
	if numLines <= 0 {
		return
	}

	reader := bufio.NewReaderSize(file, 64*1024)
	writer := bufio.NewWriterSize(os.Stdout, 64*1024)

	var newlines int64
	for newlines < numLines {
		chunk, err := reader.ReadSlice('\n')
		if len(chunk) > 0 {
			if _, werr := writer.Write(chunk); werr != nil {
				fatal(werr)
			}
		}
		if err == bufio.ErrBufferFull {
			continue
		}
		if err == nil {
			newlines++
			continue
		}
		if err == io.EOF {
			break
		}
		fatal(err)
	}

	if err := writer.Flush(); err != nil {
		fatal(err)
	}
}

func tailLines(file *hdfs.FileReader, numLines int64) {
	if numLines <= 0 {
		return
	}

	fileSize := file.Stat().Size()
	if fileSize == 0 {
		return
	}

	buf := make([]byte, tailSearchSize)
	printOffset := int64(0)
	remaining := numLines

	for end := fileSize; end > 0; {
		start := end - tailSearchSize
		if start < 0 {
			start = 0
		}
		chunkLen := int(end - start)
		n, err := file.ReadAt(buf[:chunkLen], start)
		if err != nil && err != io.EOF {
			fatal(err)
		}

		chunk := buf[:n]
		// Ignore a trailing newline at the very end of the file so `-n 1`
		// prints the final line rather than an empty string.
		scanEnd := len(chunk)
		if end == fileSize && scanEnd > 0 && chunk[scanEnd-1] == '\n' {
			scanEnd--
		}

		found := false
		for scanEnd > 0 {
			idx := bytes.LastIndexByte(chunk[:scanEnd], '\n')
			if idx < 0 {
				break
			}
			remaining--
			if remaining == 0 {
				printOffset = start + int64(idx) + 1
				found = true
				break
			}
			scanEnd = idx
		}

		if found {
			break
		}
		end = start
	}

	_, err := file.Seek(printOffset, io.SeekStart)
	if err != nil {
		fatal(err)
	}

	if _, err := io.CopyBuffer(os.Stdout, file, buf); err != nil {
		fatal(err)
	}
}
