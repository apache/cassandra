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

jamm is the Java agent Cassandra uses to measure the heap use of memtables, caches and other structures. Its
`MemoryMeter` class reports the size of an object or of the object graph it references, counting object headers,
alignment padding and other JVM overhead.

This directory holds the `src/` and `test/` trees of https://github.com/jbellis/jamm at commit
aa95057962b18a436ff12ddd9f5d0e9a3da74ae2. Its `src/` is that of the 0.4.0 release, and the JMH benchmarks differ from
the release only in the version of the agent jar they name. The package names are unchanged (`org.github.jamm`). jamm
is available under the Apache License, Version 2.0; see `LICENSE.txt` at the root of the Cassandra repository.

# Use

Cassandra starts the JVM with the jamm jar as its `-javaagent`, which lets `MemoryMeter` use the `Instrumentation`
API. For example:

    MemoryMeter meter = MemoryMeter.builder().build();
    meter.measure(object);
    meter.measureDeep(object);

`measure` returns an object's shallow size. `measureDeep` also counts reachable objects, skipping types annotated
with `@Unmetered` and ignoring references through annotated fields.

The example follows the
[upstream README](https://github.com/jbellis/jamm/blob/aa95057962b18a436ff12ddd9f5d0e9a3da74ae2/README.md), which
describes the measurement strategies, object graph crawling and `ByteBuffer` measurement modes.
