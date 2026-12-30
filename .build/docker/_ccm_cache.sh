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

# Keeps the old versions ccm compiles for the upgrade dtests, so that the agent's next cells start with them.
# ccm uses a compiled version that is not behind its branch, and pulls and compiles it again otherwise.
#
#   _ccm_cache.sh seed <cache dir> <ccm repository dir>   bring each version's latest into the repository
#   _ccm_cache.sh save <cache dir> <ccm repository dir>   keep the versions ccm compiled in the repository
#
# The cache holds <version dir>/<commit>, and <version dir>/latest linking to one of them. Copies are hard links.
# The build writes its files in place, but ccm compiles a version again only after `ant realclean`, and Accord's
# build starts with a clean; git replaces the files it checks out. Git's own files and gradle's caches change in
# place, so they are copied, and the caches dropped.

if [ "$#" -ne 3 ] || [[ ! "$1" =~ ^(seed|save)$ ]] ; then
    echo >&2 "Usage: $0 seed|save <cache dir> <ccm repository dir>"
    exit 1
fi
action=$1
cache=$2
repository=$3

_copy() {
    local from=$1 to=$2
    cp -al "${from}" "${to}" || return 1
    find "${to}" -name .gradle -type d -prune -exec rm -rf {} + || return 1
    # git's objects never change, its other files can
    find "${to}/.git" -type d -name objects -prune -o -type f -links +1 -print0 | while IFS= read -r -d '' file ; do
        cp -p "${file}" "${file}.copy" && mv -f "${file}.copy" "${file}" || exit 1
    done
}

# Whether ccm compiled the version: it compiles after a pull, and a cell can stop before it is done. It checks files
# that `ant jar` writes, none older than the pull: DatabaseDescriptor.class, a core class every branch compiles, and
# the last files it writes, as only they show it finished. Those differ by branch: fqltool.jar on 4.0, the poms on
# 4.1 and 5.0, and the nodetool completion since 6.0. A branch that changes them is not saved, as _save logs.
_compiled() {
    local dir=$1 file
    local files=("${dir}"/build/classes/main/org/apache/cassandra/config/DatabaseDescriptor.class)
    files+=("${dir}"/build/tools/lib/fqltool.jar "${dir}"/build/tmp-*-deps.pom)
    [ ! -f "${dir}/.build/build-autocomplete.xml" ] || files+=("${dir}/build/autocomplete/nodetool")
    for file in "${files[@]}" ; do
        [ -f "${file}" ] && [ ! "${dir}/.git/ORIG_HEAD" -nt "${file}" ] || return 1
    done
}

_seed() {
    for latest in "${cache}"/*/latest ; do
        [ -d "${latest}" ] || continue
        local version="${latest%/latest}"
        version="${version##*/}"
        [ -e "${repository}/${version}" ] && continue
        if _copy "$(readlink -f "${latest}")" "${repository}/${version}" ; then
            # in use, so not pruned, see cleanAgent in .jenkins/Jenkinsfile
            touch -h "${latest}"
            echo "ccm cache: ${version} at $(readlink "${latest}")"
        else
            rm -rf "${repository}/${version}"
        fi
    done
}

_save() {
    mkdir -p "${cache}" || return 0
    # no copies on a small disk
    local free_gib=$(df --output=avail -B 1073741824 "${cache}" | tail -1 | tr -d ' ')
    [ "${free_gib:-0}" -ge 20 ] || return 0
    for dir in "${repository}"/githubCOLON* ; do
        [ -d "${dir}" ] || continue
        if ! _compiled "${dir}" ; then
            echo "ccm cache: not saving ${dir##*/}, its build is incomplete"
            continue
        fi
        local commit=$(git -C "${dir}" rev-parse HEAD 2>/dev/null) || continue
        local versions="${cache}/${dir##*/}"
        [ "$(readlink "${versions}/latest" 2>/dev/null)" != "${commit}" ] || continue
        if [ ! -d "${versions}/${commit}" ] ; then
            local tmp="${versions}/${commit}.$$"
            mkdir -p "${versions}" && _copy "${dir}" "${tmp}" && mv -T "${tmp}" "${versions}/${commit}" 2>/dev/null
            rm -rf "${tmp}"
        fi
        [ -d "${versions}/${commit}" ] || continue
        ln -sfn "${commit}" "${versions}/latest.$$" && mv -T "${versions}/latest.$$" "${versions}/latest"
        echo "ccm cache: saved ${dir##*/} at ${commit}"
    done
}

_${action}
exit 0
