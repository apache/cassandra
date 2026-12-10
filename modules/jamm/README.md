# jamm

Jamm provides `MemoryMeter`, a Java agent to measure actual object memory use including JVM overhead.
Cassandra uses it to measure the heap use of memtables, caches and other structures.

This directory holds the `src/` and `test/` trees of https://github.com/jbellis/jamm at commit
aa95057962b18a436ff12ddd9f5d0e9a3da74ae2, whose sources are those of the 0.4.0 release. The package names are
unchanged (`org.github.jamm`). jamm is available under the Apache License, Version 2.0; see `LICENSE.txt` at the root
of the Cassandra repository.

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
