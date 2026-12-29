#!/bin/bash
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

#
# Exercise the .build/docker/*.sh wrapper scripts against a stub `docker`.
#
# The stub answers the host queries and records every call, so these cases test the
# argument parsing without a container.  Two pieces of parsing need the coverage:
# the optional positional java version in _docker_run.sh, and the long flags in
# .build/docker/run-tests.sh.  Both decide what the container is told to run.
#
# Usage: .build/sh/test/stub-docker-cases.sh
#

set -o nounset
set -o pipefail

export cassandra_dir="$(cd -- "$(dirname -- "$0")/../../.." && pwd)"
STUB_DIR="$(mktemp -d)"
trap 'rm -rf "${STUB_DIR}"' EXIT

export STUB_INVOCATIONS="${STUB_DIR}/invocations"
export build_dir="${STUB_DIR}/dist"
mkdir -p "${STUB_DIR}/bin" "${build_dir}"

# defines run_case(), the expect_* assertions and report()
# shellcheck source=.build/sh/test/_test-harness.sh
. "$(dirname -- "$0")/_test-harness.sh"

# the m2 repository is only mounted, so keep it out of the developer's home
export m2_dir="${STUB_DIR}/m2"

java_default="$(grep 'property\s*name="java.default"' "${cassandra_dir}/build.xml" | sed -ne 's/.*value="\([^"]*\)".*/\1/p')"

# the stub docker. It records every call, and answers the three host queries that
# .build/docker/run-tests.sh reads: the cpu count, the memory size and the cpu limit.
cat > "${STUB_DIR}/bin/docker" <<'STUB'
#!/bin/sh
echo "docker $*" >> "${STUB_INVOCATIONS}"
case "$1" in
  --version) echo "Docker version 0.0.0-stub, build stub" ;;
  info)      echo " CPUs: 8" ;;
  images)    echo "stub-image-id" ;;
  run)
    # `docker run --rm alpine … nproc --all` and `… free -b` ask the host, not the image
    for _a in "$@"; do
      case "${_a}" in
        nproc) echo 8 ; exit 0 ;;
        free)  echo "Mem: 34359738368 0 0" ; exit 0 ;;
      esac
    done
    echo "stub-container-id"
    ;;
esac
exit 0
STUB
chmod +x "${STUB_DIR}/bin/docker"
export PATH="${STUB_DIR}/bin:${PATH}"

reset_stub() {
  rm -f "${STUB_INVOCATIONS}"
  : > "${STUB_INVOCATIONS}"
}

################################
#
# Cases: _docker_run.sh, and the optional positional java version
#
################################

reset_stub
run_case "${cassandra_dir}/.build/docker/_docker_run.sh" -h
expect_rc "_docker_run.sh -h exits 0" 0
expect_out "_docker_run.sh -h documents the script arguments" "script arguments"

# with no version, the default applies and the flag still reaches the run script
reset_stub
run_case "${cassandra_dir}/.build/docker/_docker_run.sh" bullseye-build.docker build-jars.sh --clean
expect_rc "_docker_run.sh runs with no java version" 0
expect_out "_docker_run.sh reports the default java version" "Defaulting to java ${java_default}"
expect_invocation "_docker_run.sh sets the default java version" "_set_java.sh ${java_default}"
expect_invocation "_docker_run.sh passes --clean to build-jars.sh" "build-jars.sh --clean"

# with a version, the run script must not receive it as one of its own arguments
reset_stub
run_case "${cassandra_dir}/.build/docker/_docker_run.sh" bullseye-build.docker build-jars.sh 8 --clean
expect_rc "_docker_run.sh runs with a java version" 0
expect_no_out "_docker_run.sh does not default when a version is given" "Defaulting to java"
expect_invocation "_docker_run.sh sets the given java version" "_set_java.sh 8"
expect_invocation "_docker_run.sh still passes --clean" "build-jars.sh --clean"
expect_no_invocation "_docker_run.sh does not pass the version to the run script" "build-jars.sh 8"

# a leading - marks a run script argument, so -s must never be read as a java version
reset_stub
run_case "${cassandra_dir}/.build/docker/_docker_run.sh" bullseye-build.docker build-jars.sh -s
expect_rc "_docker_run.sh reads -s as a run script argument" 0
expect_invocation "_docker_run.sh sets the default java version before -s" "_set_java.sh ${java_default}"
expect_invocation "_docker_run.sh passes -s to build-jars.sh" "build-jars.sh -s"

reset_stub
run_case "${cassandra_dir}/.build/docker/_docker_run.sh" bullseye-build.docker build-jars.sh 99
expect_rc "_docker_run.sh rejects an unsupported java version" 1
expect_out "_docker_run.sh names the supported java versions" "Java version is not in"

reset_stub
run_case "${cassandra_dir}/.build/docker/_docker_run.sh" no-such.docker build-jars.sh
expect_rc "_docker_run.sh rejects a missing dockerfile" 1
expect_out "_docker_run.sh names the missing dockerfile" "no-such.docker must exist"

# docker accepts [a-zA-Z0-9][a-zA-Z0-9_.-] in a container name only. four call sites pass a
# run_script that holds a directory, so the name must not carry the directory separator
reset_stub
run_case "${cassandra_dir}/.build/docker/_docker_run.sh" almalinux-build.docker docker/_build-redhat.sh 8
expect_rc "_docker_run.sh runs a run_script under a directory" 0
expect_invocation "_docker_run.sh names the container after the run_script alone" "\-\-name cassandra_almalinux-build_build-redhat_jdk8__"
expect_no_invocation "_docker_run.sh puts no directory separator in the container name" "\-\-name [^ ]*/"

# .build/docker/build-redhat.sh passes a quoted java version that can be empty, followed by
# the rpm_dist positional. an empty version must default, and must not shift rpm_dist away
reset_stub
run_case "${cassandra_dir}/.build/docker/_docker_run.sh" almalinux-build.docker docker/_build-redhat.sh "" rpm
expect_rc "_docker_run.sh runs with an empty java version and a trailing positional" 0
expect_out "_docker_run.sh defaults on an empty java version" "Defaulting to java ${java_default}"
# the empty argument stays in $@, so the command holds two spaces. the shell inside the
# container collapses them, and the run script still reads rpm as its first argument
expect_invocation "_docker_run.sh passes the trailing positional on" "_build-redhat.sh  *rpm"

# the same call site with the version given
reset_stub
run_case "${cassandra_dir}/.build/docker/_docker_run.sh" almalinux-build.docker docker/_build-redhat.sh 8 rpm
expect_rc "_docker_run.sh runs with a java version and a trailing positional" 0
expect_invocation "_docker_run.sh sets the java version before the positional" "_set_java.sh 8"
expect_invocation "_docker_run.sh passes only the positional to the run script" "_build-redhat.sh rpm"
expect_no_invocation "_docker_run.sh does not pass the version with the positional" "_build-redhat.sh 8"

# build-debian.sh is a plain _docker_run.sh call again: debian/rules no longer
# runs `ant realclean`, so Ant writes to the bind-mounted DIST_DIR (ANT_OPTS)
# and install reads the jar from BUILD_DIR, and no sidecar package directory
# is needed to keep build/ removable. The java version must still reach the
# container, and no CASSANDRA_DOCKER_USE_DEFAULT_BUILD_DIR may suppress the
# -Dbuild.dir redirection.
reset_stub
run_case "${cassandra_dir}/.build/docker/build-debian.sh" 8
expect_rc "build-debian.sh runs with a java version" 0
expect_invocation "build-debian.sh delegates to _docker_run.sh for _build-debian.sh" "docker/_build-debian.sh"
expect_invocation "build-debian.sh passes the java version on" "_set_java.sh 8"
expect_invocation "build-debian.sh points Ant at the bind-mounted DIST_DIR" "ANT_OPTS=\"-Dbuild.dir"

# _docker_run.sh still honours the escape hatch for build-redhat.sh (rpmbuild's
# nested Ant must keep the default build/ in its extracted source tree)
reset_stub
CASSANDRA_DOCKER_USE_DEFAULT_BUILD_DIR=true run_case "${cassandra_dir}/.build/docker/_docker_run.sh" almalinux-build.docker docker/_build-redhat.sh 8 rpm
expect_rc "_docker_run.sh runs with CASSANDRA_DOCKER_USE_DEFAULT_BUILD_DIR" 0
expect_no_invocation "_docker_run.sh drops -Dbuild.dir when the escape hatch is set" "ANT_OPTS=\"-Dbuild.dir"

################################
#
# Cases: _set_java.sh argument handling (no java is actually installed here)
#
################################

reset_stub
run_case "${cassandra_dir}/.build/docker/_set_java.sh" -h
# -h exits 1 (documented), but must not touch the java alternatives
[ "${LAST_RC}" -eq 1 ] && pass "_set_java.sh -h exits 1" || fail "_set_java.sh -h exits 1: got ${LAST_RC}"
expect_out "_set_java.sh -h documents 'all'" "all"

reset_stub
run_case "${cassandra_dir}/.build/docker/_set_java.sh" 99
[ "${LAST_RC}" -eq 1 ] && pass "_set_java.sh rejects an unsupported version" || fail "_set_java.sh rejects an unsupported version: got ${LAST_RC}"
expect_out "_set_java.sh names the supported versions" "Java version is not in"

reset_stub
run_case "${cassandra_dir}/.build/docker/_set_java.sh" 11 bogus
[ "${LAST_RC}" -eq 1 ] && pass "_set_java.sh rejects a second argument that is not 'all'" || fail "_set_java.sh rejects a bad second argument: got ${LAST_RC}"
expect_out "_set_java.sh explains the second argument" "second argument must be 'all'"

################################
#
# Cases: docker/run-tests.sh, and its long flags
#
################################

reset_stub
run_case "${cassandra_dir}/.build/docker/run-tests.sh" -h
expect_rc "docker/run-tests.sh -h exits 0" 0
expect_out "docker/run-tests.sh -h documents --summary" "-s, --summary"

reset_stub
run_case "${cassandra_dir}/.build/docker/run-tests.sh" -a test -t StorageServiceServerTest -j 8 -s
expect_rc "docker/run-tests.sh runs with short flags" 0
# two assertions, as an empty split_chunk_arg leaves a double space between -a and -t
expect_invocation "docker/run-tests.sh passes the target on" "_docker_init_tests.sh \-a test"
expect_invocation "docker/run-tests.sh passes the test name and -s on" "\-t StorageServiceServerTest \-s"
expect_invocation "docker/run-tests.sh sets java from -j" "_set_java.sh 8"

# the long flags must reach the container as the same short flags
reset_stub
run_case "${cassandra_dir}/.build/docker/run-tests.sh" --target test --test StorageServiceServerTest --java 8 --summary
expect_rc "docker/run-tests.sh runs with long flags" 0
expect_invocation "docker/run-tests.sh turns --target into -a" "_docker_init_tests.sh \-a test"
expect_invocation "docker/run-tests.sh turns --test and --summary into -t and -s" "\-t StorageServiceServerTest \-s"
expect_invocation "docker/run-tests.sh sets java from --java" "_set_java.sh 8"

reset_stub
run_case "${cassandra_dir}/.build/docker/run-tests.sh" --target bogus-target
expect_rc "docker/run-tests.sh rejects an unknown target type" 1
expect_out "docker/run-tests.sh names the unknown target type" "Invalid test target type"

reset_stub
run_case "${cassandra_dir}/.build/docker/run-tests.sh" --target
expect_rc "docker/run-tests.sh rejects a long flag with no argument" 1
expect_out "docker/run-tests.sh says which flag needs an argument" "requires an argument"

# run-python-dtests.sh has no summary mode, so the flag must be refused before any docker work
reset_stub
run_case "${cassandra_dir}/.build/docker/run-tests.sh" --target dtest --summary
expect_rc "docker/run-tests.sh rejects --summary for a dtest target" 1
expect_out "docker/run-tests.sh explains the refused --summary" "has no summary mode"
expect_no_invocation "docker/run-tests.sh starts no container for a refused --summary" "docker run"

# with no target, that same guard must not fire on an empty test_target
reset_stub
run_case "${cassandra_dir}/.build/docker/run-tests.sh" --summary
expect_rc "docker/run-tests.sh rejects --summary with no target" 1
expect_out "docker/run-tests.sh names the missing target, not the summary mode" "resource limits unconfigured"

# an argument this script does not know reaches the downstream script
reset_stub
run_case "${cassandra_dir}/.build/docker/run-tests.sh" -a test -t StorageServiceServerTest -b 4.1
expect_rc "docker/run-tests.sh runs with an argument it does not know" 0
expect_invocation "docker/run-tests.sh passes the unknown argument downstream" "\-b 4.1"

# dtest-upgrade* runs upgrade paths from 2.2/3.x, which are JDK 8 only, so the
# container must get 'all' (JAVA<n>_HOME for every supported version) and a JDK 8
# pre-fetch before ccm starts, even when the run itself is on the default JDK 11.
# Plain dtest targets must not get either.
_dtest_stub_dir="${STUB_DIR}/cassandra-dtest"
mkdir -p "${_dtest_stub_dir}"
touch "${_dtest_stub_dir}/dtest.py"
cassandra_dtest_dir="${_dtest_stub_dir}" run_case "${cassandra_dir}/.build/docker/run-tests.sh" -a dtest-upgrade -c 1/128 -j 11
[ "${LAST_RC}" -eq 0 ] && pass "docker/run-tests.sh runs dtest-upgrade on jdk 11" || fail "docker/run-tests.sh runs dtest-upgrade on jdk 11: got ${LAST_RC}"
expect_invocation "docker/run-tests.sh sets 'all' java homes for dtest-upgrade" "_set_java.sh 11 all"
expect_invocation "docker/run-tests.sh pre-fetches JDK 8 for dtest-upgrade" "_ensure_jdk8.sh"
# the seeded ccm branches are refreshed (and rebuilt under the JDK ccm will run
# them on) before ccm starts, so ccm's behind-check never runs its JDK-blind
# `ant realclean`; the ambient JDK is passed so a JDK 11-built 4.0 checkout is
# not handed to a JDK 8 cell (build.xml compiles with source/target ${ant.java.version})
expect_invocation "docker/run-tests.sh refreshes the seeded ccm branches for dtest-upgrade" "_refresh_ccm_repositories.sh 11"

cassandra_dtest_dir="${_dtest_stub_dir}" run_case "${cassandra_dir}/.build/docker/run-tests.sh" -a dtest-upgrade-novnode -c 1/128 -j 11
[ "${LAST_RC}" -eq 0 ] && pass "docker/run-tests.sh runs dtest-upgrade-novnode on jdk 11" || fail "docker/run-tests.sh runs dtest-upgrade-novnode on jdk 11: got ${LAST_RC}"
expect_invocation "docker/run-tests.sh sets 'all' java homes for dtest-upgrade-novnode" "_set_java.sh 11 all"
expect_invocation "docker/run-tests.sh pre-fetches JDK 8 for dtest-upgrade-novnode" "_ensure_jdk8.sh"

reset_stub
cassandra_dtest_dir="${_dtest_stub_dir}" run_case "${cassandra_dir}/.build/docker/run-tests.sh" -a dtest -c 1/64 -j 11
[ "${LAST_RC}" -eq 0 ] && pass "docker/run-tests.sh runs plain dtest on jdk 11" || fail "docker/run-tests.sh runs plain dtest on jdk 11: got ${LAST_RC}"
expect_invocation "docker/run-tests.sh sets only the requested java for plain dtest" "_set_java.sh 11"
expect_no_invocation "docker/run-tests.sh does not set 'all' java homes for plain dtest" "_set_java.sh 11 all"
expect_no_invocation "docker/run-tests.sh does not pre-fetch JDK 8 for plain dtest" "_ensure_jdk8.sh"
expect_no_invocation "docker/run-tests.sh does not refresh ccm branches for plain dtest" "_refresh_ccm_repositories.sh"

# the sibling docker scripts take the java version positionally, so refuse that form here
# rather than let the downstream script reject the token after the container is up
java_supported="$(grep 'property\s*name="java.supported"' "${cassandra_dir}/build.xml" | sed -ne 's/.*value="\([^"]*\)".*/\1/p')"
for _v in ${java_supported//,/ } ; do
  reset_stub
  run_case "${cassandra_dir}/.build/docker/run-tests.sh" -a test "${_v}"
  expect_rc "docker/run-tests.sh rejects a positional java version ${_v}" 1
  expect_out "docker/run-tests.sh names -j for the positional ${_v}" "Use '-j ${_v}'"
  expect_no_invocation "docker/run-tests.sh starts no container for the positional ${_v}" "docker run"
done

# the guard reads whole arguments only, so a version inside a value must survive it
reset_stub
run_case "${cassandra_dir}/.build/docker/run-tests.sh" -a test -t StorageServiceServerTest -b cassandra-11
expect_rc "docker/run-tests.sh keeps an argument that merely contains a java version" 0
expect_invocation "docker/run-tests.sh passes that argument downstream" "\-b cassandra-11"

################################
#
# Cases: docker/run-tests.sh, and the deprecated positional arguments
#
################################

# the legacy form is <target> [<test regexp|chunk>] [<java version>]
reset_stub
run_case "${cassandra_dir}/.build/docker/run-tests.sh" test StorageServiceServerTest 8
expect_rc "docker/run-tests.sh runs three legacy arguments" 0
expect_out "docker/run-tests.sh shows the flags the legacy arguments became" "format: -a test -t StorageServiceServerTest -j 8"
expect_invocation "docker/run-tests.sh sets java from the third legacy argument" "_set_java.sh 8"

reset_stub
run_case "${cassandra_dir}/.build/docker/run-tests.sh" test 1/8
expect_rc "docker/run-tests.sh reads a legacy X/Y as a chunk" 0
expect_invocation "docker/run-tests.sh turns the legacy chunk into -c" "_docker_init_tests.sh \-a test \-c 1/8"

# with two legacy arguments the second reads as the java version, not as a test name regexp
reset_stub
run_case "${cassandra_dir}/.build/docker/run-tests.sh" test 8
expect_rc "docker/run-tests.sh runs two legacy arguments" 0
expect_out "docker/run-tests.sh shows the second legacy argument as -j" "format: -a test  -j 8"
expect_invocation "docker/run-tests.sh sets java from the second legacy argument" "_set_java.sh 8"
expect_no_invocation "docker/run-tests.sh reads no test name regexp from it" "\-t 8"

report stub-docker
