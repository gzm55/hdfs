#!/usr/bin/env bats

load helper

setup() {
  $HDFS mkdir -p /_test_cmd/rm/dir
  $HDFS touch /_test_cmd/rm/a
  $HDFS touch /_test_cmd/rm/b
  $HDFS touch /_test_cmd/rm/dir/c
}

@test "rm" {
  run $HDFS rm /_test_cmd/rm/a
  assert_success
  assert_output "Deleted /_test_cmd/rm/a"

  run $HDFS ls /_test_cmd/rm/a
  assert_failure
}

@test "rm dir" {
  run $HDFS rm -r /_test_cmd/rm/dir
  assert_success
  assert_output "Deleted /_test_cmd/rm/dir"

  run $HDFS ls /_test_cmd/rm/dir
  assert_failure
}

@test "rm dir without -r" {
  run $HDFS rm /_test_cmd/rm/dir
  assert_failure
  assert_output "remove /_test_cmd/rm/dir: file is a directory"
}

@test "rm dir without -r, but with -f" {
  run $HDFS rm -f /_test_cmd/rm/dir
  assert_failure
  assert_output "remove /_test_cmd/rm/dir: file is a directory"
}

@test "rm nonexistent" {
  run $HDFS rm /_test_cmd/nonexistent /_test_cmd/nonexistent2
  assert_failure
  assert_output <<OUT
remove /_test_cmd/nonexistent: file does not exist
remove /_test_cmd/nonexistent2: file does not exist
OUT
}

@test "rm nonexistent with -f" {
  run $HDFS rm -f /_test_cmd/nonexistent /_test_cmd/nonexistent2
  assert_success
  assert_output ""
}

# atime and mtime in milliseconds, so no sleep is needed and atime is checked too.
dir_times() { $HDFS stat '%X %Y' "$1"; }

@test "rm --preserveDirTs keeps parent times (trash path)" {
  before=$(dir_times /_test_cmd/rm)
  run $HDFS -Dfs.trash.interval=1440 rm --preserveDirTs /_test_cmd/rm/a
  assert_success
  after=$(dir_times /_test_cmd/rm)
  [ "$before" = "$after" ]
}

@test "rm --skipTrash --preserveDirTs keeps parent times (delete path)" {
  before=$(dir_times /_test_cmd/rm)
  run $HDFS rm --skipTrash --preserveDirTs /_test_cmd/rm/b
  assert_success
  after=$(dir_times /_test_cmd/rm)
  [ "$before" = "$after" ]
}

@test "rmdir --preserveDirTs keeps parent times" {
  $HDFS mkdir /_test_cmd/rm/empty
  before=$(dir_times /_test_cmd/rm)
  run $HDFS rmdir --preserveDirTs /_test_cmd/rm/empty
  assert_success
  after=$(dir_times /_test_cmd/rm)
  [ "$before" = "$after" ]
}

@test "rm without --preserveDirTs changes parent mtime" {
  before=$(dir_times /_test_cmd/rm)
  run $HDFS rm /_test_cmd/rm/a
  assert_success
  after=$(dir_times /_test_cmd/rm)
  [ "$before" != "$after" ]
}

@test "rmdir without --preserveDirTs changes parent mtime" {
  $HDFS mkdir /_test_cmd/rm/empty
  before=$(dir_times /_test_cmd/rm)
  run $HDFS rmdir /_test_cmd/rm/empty
  assert_success
  after=$(dir_times /_test_cmd/rm)
  [ "$before" != "$after" ]
}

@test "rm -f --preserveDirTs on a nonexistent file leaves parent times unchanged" {
  before=$(dir_times /_test_cmd/rm)
  run $HDFS rm -f --preserveDirTs /_test_cmd/rm/does-not-exist
  assert_success
  after=$(dir_times /_test_cmd/rm)
  [ "$before" = "$after" ]
}

teardown() {
  $HDFS rm -r /_test_cmd/rm >/dev/null 2>&1 || true
}
