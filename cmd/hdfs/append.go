package main

import (
	"errors"
	"io"
	"os"

	"github.com/colinmarc/hdfs/v2"
)

func appendToFile(args []string) {
	if len(args) < 2 {
		fatalWithUsage()
	}

	dests, nn, err := normalizePaths(args[len(args)-1:])
	if err != nil {
		fatal(err)
	}

	client, err := getClient(nn)
	if err != nil {
		fatal(err)
	}
	dest := resolvePath(client, dests[0])

	var writer *hdfs.FileWriter
	created := false
	info, err := client.Stat(dest)
	if err == nil {
		if info.IsDir() {
			fatal(&os.PathError{"appendToFile", dest, errors.New("is a directory")})
		}

		writer, err = client.Append(dest)
	} else if os.IsNotExist(err) {
		writer, err = client.Create(dest)
		created = true
	} else {
		fatal(err)
	}

	if err != nil {
		fatal(err)
	}

	abortWriter := func() {
		if created {
			_ = writer.Abandon()
			_ = client.Remove(dest)
		} else {
			_ = writer.Close()
		}
	}

	buf := make([]byte, copyBufSize)
	for _, source := range args[:len(args)-1] {
		if err := copyAppendSource(writer, source, buf); err != nil {
			abortWriter()
			fatal(err)
		}
	}

	if err := closeWriter(writer); err != nil {
		fatal(err)
	}
}

func copyAppendSource(writer *hdfs.FileWriter, source string, buf []byte) error {
	if source == "-" {
		_, err := io.CopyBuffer(writer, os.Stdin, buf)
		return err
	}

	file, err := os.Open(source)
	if err != nil {
		return err
	}
	defer file.Close()

	_, err = io.CopyBuffer(writer, file, buf)
	return err
}
