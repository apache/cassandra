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
# distributed under the License is distributed on an "IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

#
# Fast-forward ccm's seeded branches to their remotes and rebuild the ones that moved.
#
# ccm recompiles a cached branch that is behind its remote, but runs `ant realclean`
# with the ambient JDK.  The python dtest-upgrade cells run on JDK 8 (the 2.2/3.x
# nodes need it, and the local jar is built for the cell's JDK), while 5.0+ and trunk
# build.xml fail outright under JDK 8 -- so every cached 5.0/trunk checkout that is
# behind fails with "Could not run 'ant realclean'" and every test using it fails.
# compile_version() does pick the branch's JDK, but only after the realclean has
# already run.  This script does the same pull + realclean + jar here, under the JDK
# the branch supports, so ccm then sees an up-to-date, already-built checkout.
#
# The seeded checkouts' origin is the image's _git_cache_apache, a bare clone
# baked into the image and never refreshed from GitHub, so the cache itself
# is fetched from GitHub first (as ccm's clone_development does), or every
# checkout looks up to date here and behind to ccm.
#
# The JDK is the one ccm will run the branch on in this cell, not just any one
# the branch supports: build.xml compiles with source/target ${ant.java.version},
# so a 4.0 checkout built here on JDK 11 cannot be launched by the cell's JDK 8,
# and a 5.0 checkout built on JDK 17 cannot be launched on the JDK 11 ccm picks
# for it in a JDK 8 cell.  ccm's update_java_version uses the ambient JDK when
# the branch supports it and otherwise the closest supported one, so the refresh
# does the same, from the ambient JDK passed in as $1 (the cell's -j).
#

if [ "$1" == "-h" ]; then
   echo "$0 [-h] [<java version>]"
   echo " this script is used internally by .build/docker/run-tests.sh to bring the"
   echo " prepopulated ccm repositories (see _copy_ccm_repositories.sh) up to date"
   echo " the optional java version is the ambient JDK of the cell, as in _set_java.sh"
   exit 1
fi

# the ambient JDK of the cell: $1, else JAVA_HOME's major version, else 8 (the only
# JDK every branch builds on, and the one ccm falls back to when nothing is set).
# normalize "1.8.0_442" to 8, "11.0.26" to 11, and so on
ambient_java_version="${1:-}"
if [ -z "${ambient_java_version}" ] && [ -n "${JAVA_HOME:-}" ]; then
    ambient_java_version=$("${JAVA_HOME}/bin/java" -version 2>&1 | head -n 1 \
        | sed -ne 's/.*version "\([^"]*\)".*/\1/p')
fi
[ -n "${ambient_java_version}" ] || ambient_java_version=8
case "${ambient_java_version}" in
    1.*) ambient_java_version="${ambient_java_version#1.}" ;;
esac
ambient_java_version="${ambient_java_version%%.*}"
[ -n "${ambient_java_version}" ] || ambient_java_version=8

command -v git >/dev/null 2>&1 || { echo >&2 "git needs to be installed"; exit 0; }
command -v ant >/dev/null 2>&1 || { echo >&2 "ant needs to be installed"; exit 0; }

[ "x${CCM_CONFIG_DIR}" != "x" ] || CCM_CONFIG_DIR="${HOME}/.ccm"
repository="${CCM_CONFIG_DIR}/repository"

# _copy_ccm_repositories.sh points every seeded checkout's origin at the
# image's _git_cache_apache, a bare clone baked into the image and never
# refreshed from GitHub.  Fetching from it would report every checkout up
# to date, while ccm -- which fetches the bare cache itself from GitHub
# before looking at a checkout (clone_development) -- sees it behind and
# runs the JDK-blind `ant realclean`.  Bring the cache up to date first, the
# same way ccm does, so the fetch below sees the real upstream state.
# Only do this when a seeded checkout actually points at it; the fetch is
# against the cache's own origin (GitHub in CI, a local path in tests), the
# same fetch ccm runs before looking at a checkout.  Retried like ccm's own
# fetch (5 attempts, backoff): a transient failure here that ccm's retried
# fetch then survives would re-create the behind state this exists to remove,
# and the checkout fetch below would report the stale cache as up to date.
git_cache="${repository}/_git_cache_apache"
if [ -d "${git_cache}" ]; then
    for dir in "${repository}"/githubCOLON*/; do
        [ -d "${dir}/.git" ] || continue
        origin=$(git -C "${dir}" config --get remote.origin.url 2>/dev/null) || true
        case "${origin}" in
            *"/_git_cache_"*) ;;
            *) continue ;;
        esac
        cache_origin=$(git -C "${git_cache}" config --get remote.origin.url 2>/dev/null) || true
        if [ -n "${cache_origin}" ]; then
            echo "ccm refresh: fetching ${git_cache} from ${cache_origin}"
            attempt=1
            while ! git -C "${git_cache}" fetch -q -fup origin '+refs/heads/*:refs/heads/*' '+refs/tags/*:refs/tags/*' 2>/dev/null; do
                [ "${attempt}" -lt 5 ] || break
                attempt=$((attempt + 1))
                echo "ccm refresh: ${git_cache} fetch failed, retry ${attempt} of 5"
                sleep $((attempt - 1))
            done
        fi
        break
    done
fi

# Print the home of JDK $1 (its bin/javac present), or fail.  JAVA<n>_HOME wins,
# then the image's /usr/lib/jvm, then a fetched JDK 8 in the maven cache, as in
# _set_java.sh.  The container has no JAVA_HOME yet when this runs, so the homes
# have to be resolved here.
_resolve_java_home() {
    local version=$1 home name
    name="JAVA${version}_HOME"
    if [ -n "${!name:-}" ] && [ -x "${!name}/bin/javac" ]; then
        printf '%s' "${!name}"
        return 0
    fi
    home=$(compgen -G "/usr/lib/jvm/java-${version}-openjdk-*/bin/javac" | head -n 1) || true
    if [ -n "${home}" ]; then
        printf '%s' "${home%/bin/javac}"
        return 0
    fi
    if [ "${version}" = "8" ] && [ -n "${CASSANDRA_DIR:-}" ]; then
        "${CASSANDRA_DIR}/.build/docker/_ensure_jdk8.sh" "${HOME}/.m2/repository/.ci-jdks"
        return $?
    fi
    return 1
}

# The JDK to build a seeded checkout with: the ambient JDK when the branch
# supports it, else the supported version closest to it (ties go to the higher
# one), as ccm's _update_java_version picks.  Falls back to 8 when build.xml
# predates java.supported (2.2/3.x), as ccm's get_supported_jdk_versions does.
# Sets JDK_HOME and JDK_VERSION.
_pick_java_home() {
    local dir=$1 supported version home
    supported=$(grep 'property\s*name="java.supported"' "${dir}/build.xml" 2>/dev/null \
                | sed -ne 's/.*value="\([^"]*\)".*/\1/p')
    [ -n "${supported}" ] || supported="8"
    local best="" best_dist=
    for version in ${supported//,/ }; do
        case "${version}" in
            1.8) version=8 ;;
        esac
        if home=$(_resolve_java_home "${version}"); then
            local dist=$(( version > ambient_java_version ? version - ambient_java_version : ambient_java_version - version ))
            if [ -z "${best}" ] || [ "${dist}" -lt "${best_dist}" ] \
               || { [ "${dist}" -eq "${best_dist}" ] && [ "${version}" -gt "${best}" ]; }; then
                best="${version}"; best_dist="${dist}"; JDK_HOME="${home}"
            fi
        fi
    done
    if [ -n "${best}" ]; then
        JDK_VERSION="${best}"
        return 0
    fi
    return 1
}

for dir in "${repository}"/githubCOLON*/; do
    [ -d "${dir}.git" ] || [ -d "${dir}/.git" ] || continue
    [ -f "${dir}/build.xml" ] || continue
    name="${dir%/}"
    name="${name##*/}"

    branch=$(git -C "${dir}" symbolic-ref --quiet --short HEAD 2>/dev/null) || continue
    [ -n "${branch}" ] || continue

    # Retried like ccm's own fetch: a transient failure here that ccm's retried
    # fetch then survives would leave a behind checkout for its JDK-blind
    # `ant realclean`.  If the state still cannot be verified, remove the
    # checkout so ccm clones and compiles fresh instead.
    fetched=0
    for attempt in 1 2 3 4 5; do
        if git -C "${dir}" fetch -q origin 2>/dev/null; then
            fetched=1
            break
        fi
        [ "${attempt}" -lt 5 ] && { echo "ccm refresh: ${name}: fetch failed, retry $((attempt + 1)) of 5"; sleep "${attempt}"; }
    done
    if [ "${fetched}" -eq 0 ]; then
        echo "ccm refresh: ${name}: fetch failed, removing the checkout"
        rm -rf "${dir}"
        continue
    fi
    case $(git -C "${dir}" status -sb 2>/dev/null) in
        *"[behind"*) ;;
        *) continue ;; # up to date, or diverged: ccm reports those itself
    esac

    echo "ccm refresh: ${name} is behind origin/${branch}, fast-forwarding and rebuilding"
    if ! git -C "${dir}" merge -q --ff-only "origin/${branch}" 2>/dev/null; then
        # ccm would pull here too, and run its JDK-blind `ant realclean` on
        # the result; nothing can be salvaged, so clone fresh instead.
        echo "ccm refresh: ${name}: cannot fast-forward origin/${branch}, removing the checkout"
        rm -rf "${dir}"
        continue
    fi

    if ! _pick_java_home "${dir}"; then
        echo "ccm refresh: ${name}: no supported JDK available, leaving the built checkout as-is"
        # the fast-forward left the previous build/ in place; ccm sees an up-to-date
        # checkout and reuses it, as it would have before the pull
        continue
    fi

    # mirror compile_version: -Duse.jdk11=true on the jar build from JDK 11+
    # (the 4.x branches' use-jdk11 gate accepts this alone; setting
    # CASSANDRA_USE_JDK11 as well would trip the inconsistency fail, and it
    # would not reach the env subshells below in any case)
    jar_opts=""
    [ "${JDK_VERSION}" -ge 11 ] && jar_opts="-Duse.jdk11=true"

    if ! ( cd "${dir}" && env JAVA_HOME="${JDK_HOME}" PATH="${JDK_HOME}/bin:${PATH}" ant realclean >/dev/null 2>&1 ) \
       || ! ( cd "${dir}" && env JAVA_HOME="${JDK_HOME}" PATH="${JDK_HOME}/bin:${PATH}" ant jar ${jar_opts} >/dev/null 2>&1 ); then
        # leave nothing half-built for ccm to mistake for a compiled checkout:
        # ccm clones and compiles fresh, under the branch's JDK, instead
        echo "ccm refresh: ${name}: build failed under JDK ${JDK_VERSION}, removing the checkout"
        rm -rf "${dir}"
    else
        echo "ccm refresh: ${name} rebuilt on JDK ${JDK_VERSION}"
    fi
done

exit 0
