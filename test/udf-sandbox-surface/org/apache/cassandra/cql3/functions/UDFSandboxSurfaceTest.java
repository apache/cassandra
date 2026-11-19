/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.cassandra.cql3.functions;

import java.io.IOException;
import java.io.InputStream;
import java.lang.reflect.Constructor;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collections;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

import org.junit.Test;
import org.objectweb.asm.Type;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

/**
 * On-demand check of the Java UDF bytecode sandbox allowlist surface against {@value #SURFACE_RESOURCE}.
 * Run with {@code ant test-udf-sandbox-surface} (or {@code -Dudf.sandbox.surface.java=/path/to/java}).
 */
public class UDFSandboxSurfaceTest
{
    private static final String SURFACE_RESOURCE = "udf-sandbox-surface.txt";
    private static final String EXTRA_INSECURE_PREFIX = "extra-insecure ";
    private static final String OWNER_PREFIX = "owner ";

    /**
     * Fails when a JDK or dependency change makes another member usable from UDFs, until {@value #SURFACE_RESOURCE}
     * or the policy is updated. The resource header describes the format.
     */
    @Test
    public void testAdmittedMembersMatchRecordedSurface() throws IOException, NoSuchFieldException
    {
        Set<String> recorded;
        try (InputStream in = UDFSandboxSurfaceTest.class.getClassLoader().getResourceAsStream(SURFACE_RESOURCE))
        {
            assertNotNull(SURFACE_RESOURCE, in);
            recorded = parseSurface(new String(in.readAllBytes(), StandardCharsets.UTF_8));
        }

        Set<String> current = currentSurface();
        assertTrue(current.contains("java/util/ArrayList <init>()V"));
        Set<String> unexpected = new TreeSet<>(current);
        unexpected.removeAll(recorded);
        assertEquals("Unexpected members accessible to UDFs; update the policy or " + SURFACE_RESOURCE,
                     Collections.emptySet(), unexpected);
    }

    @Test
    public void testSurfaceFollowsPolicyResolution() throws NoSuchFieldException
    {
        Set<String> standard = admittedSurface(UDFSandboxPolicy.STANDARD);
        // an Object method through an interface owner resolves to Object
        assertTrue(standard.contains("java/util/Iterator toString()Ljava/lang/String; java/lang/Object"));
        // inherited declarations are recorded with their declaring class, listed or not
        assertTrue(standard.contains("java/lang/NumberFormatException getMessage()Ljava/lang/String; java/lang/Throwable"));
        assertTrue(standard.contains("java/util/ArrayList containsAll(Ljava/util/Collection;)Z java/util/AbstractCollection"));
        assertTrue(standard.contains("java/util/SimpleTimeZone getTimeZone(Ljava/lang/String;)Ljava/util/TimeZone; java/util/TimeZone"));
        assertTrue(standard.contains("java/math/RoundingMode HALF_UP:Ljava/math/RoundingMode; java/math/RoundingMode"));

        // the extra-insecure policy only widens java.lang.System, and still rejects descriptors with unlisted types
        Set<String> extra = admittedSurface(UDFSandboxPolicy.EXTRA_INSECURE);
        assertTrue(extra.containsAll(standard));
        Set<String> delta = new TreeSet<>(extra);
        delta.removeAll(standard);
        assertFalse(delta.isEmpty());
        for (String row : delta)
            assertTrue(row, row.startsWith("java/lang/System ") && row.endsWith(" java/lang/System"));
        assertTrue(delta.contains("java/lang/System getProperty(Ljava/lang/String;)Ljava/lang/String; java/lang/System"));
        assertFalse(delta.toString(), delta.stream().anyMatch(r -> r.contains("getProperties") || r.contains("setOut")));
    }

    /**
     * Merges the surface of the running JDK into the file at {@code args[0]}.
     */
    public static void main(String[] args) throws IOException, NoSuchFieldException
    {
        Path file = Path.of(args[0]);
        String text = new String(Files.readAllBytes(file), StandardCharsets.UTF_8);
        StringBuilder header = new StringBuilder();
        for (String line : text.split("\n"))
            if (line.startsWith("#"))
                header.append(line).append('\n');
        Set<String> rows = parseSurface(text);
        rows.addAll(currentSurface());
        Files.write(file, (header + formatSurface(rows)).getBytes(StandardCharsets.UTF_8));
    }

    /** Rows {@code [extra-insecure ]<declaring class> <member>} and {@code [extra-insecure ]owner <owner> <declaring class>}. */
    private static Set<String> currentSurface() throws NoSuchFieldException
    {
        Set<String> standard = surfaceRows(admittedSurface(UDFSandboxPolicy.STANDARD));
        Set<String> rows = new TreeSet<>(standard);
        for (String row : surfaceRows(admittedSurface(UDFSandboxPolicy.EXTRA_INSECURE)))
            if (!standard.contains(row))
                rows.add(EXTRA_INSECURE_PREFIX + row);
        return rows;
    }

    /**
     * Maps rows {@code <owner> <member> <declaring class>} to one row per declared member and one per owner and
     * declaring class pair.
     */
    private static Set<String> surfaceRows(Set<String> admitted)
    {
        Set<String> rows = new TreeSet<>();
        for (String row : admitted)
        {
            String[] parts = row.split(" ");
            rows.add(parts[2] + ' ' + parts[1]);
            rows.add(OWNER_PREFIX + parts[0] + ' ' + parts[2]);
        }
        return rows;
    }

    /**
     * Enumerates candidates the way {@link UDFSandboxPolicy} resolves them: public methods, constructors and fields of
     * each listed class, plus Object's methods for interfaces, as rows {@code <owner> <member> <declaring class>}.
     */
    private static Set<String> admittedSurface(UDFSandboxPolicy policy) throws NoSuchFieldException
    {
        Set<String> admitted = new TreeSet<>();
        for (Map.Entry<String, UDFSandboxPolicy.Entry> e : policy.entries().entrySet())
        {
            String owner = e.getKey();
            Class<?> c = e.getValue().type;
            Set<String> members = new TreeSet<>();
            for (Method m : c.getMethods())
                members.add(m.getName() + Type.getMethodDescriptor(m));
            if (c.isInterface())
                for (Method m : Object.class.getMethods())
                    members.add(m.getName() + Type.getMethodDescriptor(m));
            for (Constructor<?> k : c.getConstructors())
                members.add("<init>" + Type.getConstructorDescriptor(k));
            for (String member : members)
            {
                int paren = member.indexOf('(');
                String name = member.substring(0, paren);
                String desc = member.substring(paren);
                if (policy.isMethodAllowed(owner, name, desc))
                    admitted.add(owner + ' ' + member + ' ' + Type.getInternalName(UDFSandboxPolicy.findMethod(c, name, desc).getDeclaringClass()));
            }
            for (Field f : c.getFields())
            {
                String desc = Type.getDescriptor(f.getType());
                if (policy.isFieldAllowed(owner, f.getName(), desc))
                    admitted.add(owner + ' ' + f.getName() + ':' + desc + ' ' + Type.getInternalName(c.getField(f.getName()).getDeclaringClass()));
            }
        }
        return admitted;
    }

    private static String formatSurface(Set<String> rows)
    {
        StringBuilder out = new StringBuilder();
        for (String row : new TreeSet<>(rows))
            out.append(row).append('\n');
        return out.toString();
    }

    private static Set<String> parseSurface(String text)
    {
        Set<String> rows = new HashSet<>();
        for (String line : text.split("\n"))
            if (!line.isEmpty() && !line.startsWith("#"))
                rows.add(line);
        return rows;
    }
}
