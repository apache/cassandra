#!/bin/bash -e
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

################################
#
# Prep
#
################################

# variables, with defaults
[ "x${CASSANDRA_DIR}" != "x" ] || { CASSANDRA_DIR="$(pwd)"; }
[ -d "${CASSANDRA_DIR}" ] || { echo >&2 "Directory ${CASSANDRA_DIR} must exist"; exit 1; }

# pre-conditions
[ -f "${CASSANDRA_DIR}/build.xml" ] || { echo >&2 "${CASSANDRA_DIR}/build.xml must exist"; exit 1; }

java_version_default=`grep 'property\s*name="java.default"' ${CASSANDRA_DIR}/build.xml |sed -ne 's/.*value="\([^"]*\)".*/\1/p'`
java_version_supported=`grep 'property\s*name="java.supported"' ${CASSANDRA_DIR}/build.xml |sed -ne 's/.*value="\([^"]*\)".*/\1/p'`

if [ "$1" == "-h" ]; then
   echo "$0 [-h] [<java version>] [all]"
   echo " if Java version is not set, it is set to ${java_version_default} by default, valid ${java_version_supported}"
   echo " 'all' also exports JAVA<n>_HOME for every supported version, so a child process (ccm) can"
   echo "   switch JVMs per node: the 2.2/3.x nodes of a dtest-upgrade run need JDK 8 even when the"
   echo "   run itself is on the default JDK. without 'all' only JAVA_HOME is set, as before"
   echo
   echo " this script is used internally by other scripts in the same directory to ensure the correct java version is used inside the docker container"
   exit 1
fi

# arguments
java_version=$1

[ "x${java_version}" != "x" ] || java_version="${java_version_default}"
regx_java_version="(${java_version_supported//,/|})"
if [[ ! "$java_version" =~ $regx_java_version ]]; then
   echo "Error: Java version is not in ${java_version_supported}, it is set to $java_version"
   exit 1
fi
if [ -n "${2:-}" ] && [ "$2" != "all" ]; then
   echo "Error: second argument must be 'all' (or unset), it is '$2'" >&2
   exit 1
fi

################################
#
# Main
#
################################

if [ "${java_version}" = "8" ] && [ -x /opt/java/openjdk8/bin/javac ]; then
    # Also accept a site-provided JDK without downloading another copy.
    export JAVA_HOME=/opt/java/openjdk8
    export PATH="${JAVA_HOME}/bin:${PATH}"
elif [ "${java_version}" = "8" ] && ! compgen -G '/usr/lib/jvm/java-8-openjdk-*/bin/javac' >/dev/null; then
    # The shared build images do not carry JDK 8. Fetch it after container startup into
    # the Maven-backed cache, which is reused by every matrix cell on this workspace.
    export JAVA_HOME="$("${CASSANDRA_DIR}/.build/docker/_ensure_jdk8.sh" "${HOME}/.m2/repository/.ci-jdks")"
    export PATH="${JAVA_HOME}/bin:${PATH}"
elif grep "^ID=" /etc/os-release | grep -q 'debian\|ubuntu' ; then
    # Select the registered /usr/lib/jvm/.../bin/java and bin/javac alternatives directly.
    # Don't use `update-java-alternatives --set java-1.<v>.0-openjdk`: it resolves the
    # package to the .../jre/bin/java variant, which the test image removes from the
    # alternatives group, so it fails silently (exit 0) leaving /usr/bin/java on the
    # default (17) while javac/JAVA_HOME point at the requested version.
    sudo update-alternatives --set java  /usr/lib/jvm/java-${java_version}-openjdk-$(dpkg --print-architecture)/bin/java
    sudo update-alternatives --set javac /usr/lib/jvm/java-${java_version}-openjdk-$(dpkg --print-architecture)/bin/javac
    export JAVA_HOME=$(readlink -f /usr/bin/javac | sed "s:/bin/javac::")
else
    sudo alternatives --set java $(alternatives --display java | grep "family java-${java_version}-openjdk" | cut -d' ' -f1)
    sudo alternatives --set javac $(alternatives --display javac | grep "family java-${java_version}-openjdk" | cut -d' ' -f1)
    export JAVA_HOME=$(readlink -f /usr/bin/javac | sed "s:/bin/javac::")
fi

echo "Using Java ${java_version} from ${JAVA_HOME}"
export "JAVA${java_version}_HOME=${JAVA_HOME}"

# Print the home of JDK $1 (its bin/javac present), or fail. For JDK 8, fall back to
# fetching Temurin 8 into the maven cache when the image carries no JDK 8 at all.
_resolve_java_home() {
    local version=$1 home
    if [ "${version}" = "8" ] && [ -x /opt/java/openjdk8/bin/javac ]; then
        printf '%s' /opt/java/openjdk8
        return 0
    fi
    home=$(compgen -G "/usr/lib/jvm/java-${version}-openjdk-*/bin/javac" | head -n 1) || true
    if [ -n "${home}" ]; then
        printf '%s' "${home%/bin/javac}"
        return 0
    fi
    if [ "${version}" = "8" ]; then
        "${CASSANDRA_DIR}/.build/docker/_ensure_jdk8.sh" "${HOME}/.m2/repository/.ci-jdks"
        return $?
    fi
    return 1
}

if [ "${2:-}" = "all" ]; then
    # Export JAVA<n>_HOME for every other supported version, so ccm can start each
    # node of an upgrade path on the JDK its version needs (e.g. JDK 8 for 2.2/3.x
    # under a JDK 11 run). JDK 8 is mandatory for that; any other version that
    # cannot be resolved is left unset, as ccm then falls back to JAVA_HOME.
    for version in ${java_version_supported//,/ }; do
        [ "${version}" = "${java_version}" ] && continue
        if home=$(_resolve_java_home "${version}"); then
            export "JAVA${version}_HOME=${home}"
        elif [ "${version}" = "8" ]; then
            echo >&2 "Error: cannot find or fetch JDK 8, needed by the 2.2/3.x nodes of a dtest-upgrade run"
            exit 1
        else
            unset "JAVA${version}_HOME"
            echo >&2 "warning: cannot find JDK ${version}, leaving JAVA${version}_HOME unset"
        fi
    done
fi
