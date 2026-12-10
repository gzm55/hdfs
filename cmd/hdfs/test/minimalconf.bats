#!/usr/bin/env bats

load helper

@test "print-minimal-config prints a configuration" {
  run $HDFS print-minimal-config
  assert_success
  [[ "$output" == *"<configuration>"* ]]
  [[ "$output" == *"<property>"* ]]
}

@test "print-minimal-config rejects extra arguments" {
  run $HDFS print-minimal-config extra
  assert_failure
}

@test "print-minimal-config honors -D override" {
  run $HDFS -Ddfs.nameservices=ns-override print-minimal-config
  assert_success
  [[ "$output" == *"<name>dfs.nameservices</name>"* ]]
  [[ "$output" == *"<value>ns-override</value>"* ]]
}

@test "print-minimal-config honors -fs override" {
  run $HDFS -fs hdfs://override-nn:8020 print-minimal-config
  assert_success
  [[ "$output" == *"<name>fs.defaultFS</name>"* ]]
  [[ "$output" == *"hdfs://override-nn:8020"* ]]
}

@test "print-minimal-config honors -conf" {
  local f
  f="$(mktemp)"
  cat >"$f" <<'XML'
<?xml version="1.0"?>
<configuration>
  <property><name>dfs.nameservices</name><value>ns-from-conf</value></property>
</configuration>
XML
  run $HDFS -conf "$f" print-minimal-config
  assert_success
  [[ "$output" == *"<value>ns-from-conf</value>"* ]]
  rm -f "$f"
}
