<!--
#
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
-->

# jamm

Jamm provides `MemoryMeter`, a Java agent to measure actual object memory use including JVM overhead.
Cassandra uses it to measure the heap use of memtables, caches and other structures.

This directory holds the `src/` and `test/` trees of https://github.com/jbellis/jamm at commit
aa95057962b18a436ff12ddd9f5d0e9a3da74ae2, whose sources are those of the 0.4.0 release. The package names are
unchanged (`org.github.jamm`). jamm is available under the Apache License, Version 2.0; see `LICENSE.txt` and
`NOTICE.txt` in this directory, which the cassandra-jamm artifact carries.

# Building and testing

The Cassandra build compiles jamm before Cassandra (`ant jar` or `ant build`), installs it in the local Maven
repository as `org.apache.cassandra:cassandra-jamm` with Cassandra's version, and ships it as
`lib/cassandra-jamm-<version>.jar`, the agent the Cassandra scripts and tests start the JVM with.

`ant jamm-test` runs the JUnit tests in `test/`, each test class in its own JVM with the jamm jar as the agent.
`-Dtest.name` picks the test classes and extra JVM arguments go in `jamm.test.jvmargs`, for example:

    ant jamm-test -Dtest.name=MemoryMeterTest
    ant jamm-test -Djamm.test.jvmargs="-XX:ObjectAlignmentInBytes=16 -XX:-UseCompressedClassPointers"

The JMH benchmarks under `test/org/github/jamm/jmh` are compiled but not run by the build.

# Use

The best way to use `MemoryMeter` is to start the JVM with `-javaagent:<path to>/jamm.jar` in order to use the
`Instrumentation` strategy to guess objects' sizes.

`MemoryMeter` can be used in your code like this:

    MemoryMeter meter = MemoryMeter.builder().build();
    meter.measure(object);
    meter.measureDeep(object);

If you want `MemoryMeter` not to measure some specific classes, you can mark the classes (or interfaces) using the
`Unmetered` annotation.

The upstream README at the commit above describes the measurement strategies, object graph crawling, `ByteBuffer`
measurement modes and the supported JVM options in detail.
