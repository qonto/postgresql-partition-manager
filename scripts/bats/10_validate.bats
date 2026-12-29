load 'test/libs/startup'

setup() {
    bats_load_library bats-support
    bats_load_library bats-assert
    ppm_setup
}

# Test for program's behavior when the configuration file is empty
@test "Program should exit when passed an empty configuration file" {
  run "$PPM_PROG" validate -c /dev/null

  assert_failure
  assert_equal "$status" 1

  # Verify that mandatory fields are reported as errors
  assert_line "ERROR: The 'Config.Partitions' field is required and cannot be empty."
}

@test "Program should report the YAML error of a malformed configuration file" {
  local config="$BATS_TEST_TMPDIR/malformed.yaml"
  printf 'partitions:\n  unit:\n\tschema: public\n' > "$config"

  run "$PPM_PROG" validate -c "$config"

  assert_failure
  assert_equal "$status" 1
  assert_output "ERROR: unable to read configuration file \"$config\": While parsing config: yaml: line 3: found character that cannot start any token"
}

@test "Program should report a configuration file that does not exist" {
  local config="$BATS_TEST_TMPDIR/missing.yaml"

  run "$PPM_PROG" validate -c "$config"

  assert_failure
  assert_equal "$status" 1
  assert_output "ERROR: unable to read configuration file \"$config\": open $config: no such file or directory"
}

@test "Program should read a configuration file without extension as YAML" {
  local config="$BATS_TEST_TMPDIR/config"
  cp configuration/valid.yaml "$config"

  run "$PPM_PROG" validate -c "$config"

  assert_success
  assert_output --partial "Configuration is valid"
}

@test "Ensure validate command executes successfully with a valid configuration file" {
  run "$PPM_PROG" validate -c configuration/valid.yaml

  assert_success
  assert_output --partial "Configuration is valid"
}
