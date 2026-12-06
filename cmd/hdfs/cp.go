package main

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"strings"

	"github.com/colinmarc/hdfs/v2"
)

// cpDirAttrs is a directory whose attributes must be copied after all of its
// children have been created.
type cpDirAttrs struct {
	source string
	dest   string
	info   os.FileInfo
}

func cp(args []string, force bool, preserve preserveAttrs, threads, queueSize int) {
	if len(args) < 2 {
		fatalWithUsage()
	}

	rawSources, srcNN, err := normalizePaths(args[:len(args)-1])
	if err != nil {
		fatal(err)
	}

	dests, destNN, err := normalizePaths(args[len(args)-1:])
	if err != nil {
		fatal(err)
	}
	if srcNN != "" && destNN != "" && srcNN != destNN {
		fatal(errMultipleNamenodeUrls)
	}
	nn := srcNN
	if nn == "" {
		nn = destNN
	}

	client, err := getClient(nn)
	if err != nil {
		fatal(err)
	}

	sources, err := expandPaths(client, rawSources)
	if err != nil {
		fatal(err)
	}

	dest := resolvePath(client, dests[0])
	destInfo, statErr := client.Stat(dest)
	destExists := statErr == nil
	if statErr != nil && !os.IsNotExist(statErr) {
		fatal(statErr)
	}

	if len(sources) > 1 && (!destExists || !destInfo.IsDir()) {
		fatal(&os.PathError{"cp", dest, errors.New("destination must be a directory")})
	}

	var pool *copyPool
	if copyThreads(threads) > 1 {
		pool = newCopyPool(threads, queueSize)
	}

	var dirs []cpDirAttrs

	for _, source := range sources {
		target := dest
		if destExists && destInfo.IsDir() {
			target = path.Join(dest, path.Base(source))
		}

		if err := copyPath(client, source, target, force, preserve, pool, &dirs); err != nil {
			fmt.Fprintln(os.Stderr, err)
			status = 1
		}
	}

	if pool != nil {
		reportCopyErrors(pool.wait())
	}

	// Apply directory attributes bottom-up after their children: creating
	// children changes the parent's modification time, and setting read-only
	// permissions earlier would block creating children.
	for i := len(dirs) - 1; i >= 0; i-- {
		dir := dirs[i]
		if err := preserveFileAttributes(client, dir.source, dir.dest, dir.info, preserve); err != nil {
			fmt.Fprintln(os.Stderr, err)
			status = 1
		}
	}
}

func copyPath(client *hdfs.Client, source, dest string, force bool, preserve preserveAttrs, pool *copyPool, dirs *[]cpDirAttrs) error {
	if source == dest {
		return &os.PathError{"cp", source, errors.New("source and destination are the same")}
	}

	info, err := client.Stat(source)
	if err != nil {
		return err
	}

	if info.IsDir() {
		return copyDir(client, source, dest, info, force, preserve, pool, dirs)
	}

	task := func() error {
		return copyFile(client, source, dest, info, force, preserve)
	}

	if pool == nil {
		return task()
	}

	pool.submit(task)
	return nil
}

func copyFile(client *hdfs.Client, source, dest string, sourceInfo os.FileInfo, force bool, preserve preserveAttrs) error {
	if destInfo, err := client.Stat(dest); err == nil {
		if destInfo.IsDir() {
			return &os.PathError{"cp", dest, errors.New("is a directory")}
		} else if !force {
			return &os.PathError{"cp", dest, os.ErrExist}
		}
	} else if !os.IsNotExist(err) {
		return err
	}

	// Open source before creating/overwriting dest so a failed source open
	// never destroys an existing destination file.
	reader, err := client.Open(source)
	if err != nil {
		return err
	}
	defer reader.Close()

	perm := os.FileMode(0)
	if preserve.permissions || preserve.acl {
		perm = hdfsPermissions(sourceInfo.Mode())
	}

	writer, err := client.CreateWithOptions(dest, hdfs.CreateOptions{
		Overwrite: force,
		Perm:      perm,
	})
	if err != nil {
		return err
	}

	buf := make([]byte, copyBufSize)
	if _, err := io.CopyBuffer(writer, reader, buf); err != nil {
		_ = writer.Abandon()
		_ = client.Remove(dest)
		return err
	}

	if err := closeWriter(writer); err != nil {
		return err
	}

	return preserveFileAttributes(client, source, dest, sourceInfo, preserve)
}

func copyDir(client *hdfs.Client, source, dest string, sourceInfo os.FileInfo, force bool, preserve preserveAttrs, pool *copyPool, dirs *[]cpDirAttrs) error {
	if dest == source || source == "/" || strings.HasPrefix(dest, source+"/") {
		return &os.PathError{"cp", dest, errors.New("cannot copy a directory into itself")}
	}

	if destInfo, err := client.Stat(dest); err == nil {
		if !destInfo.IsDir() {
			return &os.PathError{"cp", dest, errors.New("not a directory")}
		}
	} else if !os.IsNotExist(err) {
		return err
	}

	// Create directories writable first so read-only source directories can
	// still receive their children; final permissions are restored bottom-up.
	if err := client.MkdirAll(dest, 0755); err != nil {
		return err
	}
	if preserve.any() {
		*dirs = append(*dirs, cpDirAttrs{source, dest, sourceInfo})
	}

	err := client.Walk(source, func(p string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		} else if p == source {
			return nil
		}

		relative := strings.TrimPrefix(p, source)
		relative = strings.TrimPrefix(relative, "/")
		target := path.Join(dest, relative)

		if info.IsDir() {
			if err := client.MkdirAll(target, 0755); err != nil {
				return err
			}
			if preserve.any() {
				*dirs = append(*dirs, cpDirAttrs{p, target, info})
			}
			return nil
		}

		fileInfo := info
		task := func() error {
			return copyFile(client, p, target, fileInfo, force, preserve)
		}

		if pool == nil {
			return task()
		}

		pool.submit(task)
		return nil
	})
	if err != nil {
		return err
	}

	return nil
}

func preserveFileAttributes(client *hdfs.Client, source, dest string, info os.FileInfo, preserve preserveAttrs) error {
	if !preserve.any() {
		return nil
	}

	if info == nil {
		var err error
		info, err = client.Stat(source)
		if err != nil {
			return err
		}
	}
	hfi, ok := info.(*hdfs.FileInfo)
	if !ok {
		return nil
	}

	if preserve.ownership {
		destInfo, err := client.Stat(dest)
		if err != nil {
			return err
		}
		dhfi := destInfo.(*hdfs.FileInfo)
		if dhfi.Owner() != hfi.Owner() || dhfi.OwnerGroup() != hfi.OwnerGroup() {
			if err := client.Chown(dest, hfi.Owner(), hfi.OwnerGroup()); err != nil {
				return err
			}
		}
	}

	if preserve.acl {
		status, err := client.GetAclStatus(source)
		if err != nil {
			return err
		}
		if len(status.Entries) > 0 {
			if err := client.SetAcl(dest, status.Entries); err != nil {
				return err
			}
		}
	}

	if preserve.xattr {
		attrs, err := client.ListXAttrs(source)
		if err != nil {
			return err
		}
		for key, value := range attrs {
			// The raw.* namespace is only writable under /.reserved/raw.
			if strings.HasPrefix(key, "raw.") {
				continue
			}
			if err := client.SetXAttr(dest, key, value); err != nil {
				return err
			}
		}
	}

	if preserve.timestamps {
		atime := hfi.ModTime()
		if isValidTime(hfi.AccessTime()) {
			atime = hfi.AccessTime()
		}
		if err := client.Chtimes(dest, atime, hfi.ModTime()); err != nil {
			return err
		}
	}

	if preserve.permissions || preserve.acl {
		if err := client.Chmod(dest, hdfsPermissions(hfi.Mode())); err != nil {
			return err
		}
	}

	return nil
}
