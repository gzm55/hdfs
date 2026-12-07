package hdfs

import (
	"errors"
	"os"
	"syscall"
	"testing"
)

type fakeRemoteError struct {
	exception string
}

func (e fakeRemoteError) Method() string    { return "getFileInfo" }
func (e fakeRemoteError) Desc() string      { return "ERROR" }
func (e fakeRemoteError) Exception() string { return e.exception }
func (e fakeRemoteError) Message() string   { return e.exception }
func (e fakeRemoteError) Error() string     { return e.exception }

func TestInterpretException(t *testing.T) {
	cases := []struct {
		exception string
		want      error
	}{
		{fileNotFoundException, os.ErrNotExist},
		{permissionDeniedException, os.ErrPermission},
		{pathIsNotEmptyDirException, syscall.ENOTEMPTY},
		{fileAlreadyExistsException, os.ErrExist},
		{illegalArgumentException, os.ErrInvalid},
		{parentNotDirectoryException, syscall.ENOTDIR},
	}

	for _, c := range cases {
		got := interpretException(fakeRemoteError{c.exception})
		if !errors.Is(got, c.want) {
			t.Errorf("interpretException(%q) = %v, want %v", c.exception, got, c.want)
		}
	}
}
