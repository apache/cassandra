/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.cassandra;

import java.io.ByteArrayOutputStream;
import java.util.Hashtable;

import javax.xml.parsers.DocumentBuilderFactory;

import org.apache.tools.ant.taskdefs.optional.junit.JUnitTest;
import org.junit.Before;
import org.junit.Test;
import org.w3c.dom.Document;
import org.w3c.dom.Element;
import org.w3c.dom.NodeList;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;

/**
 * Regression test for the 5.0 backport which only embeds {@code <properties>} and
 * {@code <system-out>} in the JUnit XML when a suite has failures/errors. Passing
 * suites (e.g. {@code ActiveCompactionsTest}) otherwise embed their entire console
 * output, flooding the XML reports.
 */
public class CassandraXMLJUnitResultFormatterTest
{
    private CassandraXMLJUnitResultFormatter formatter;
    private ByteArrayOutputStream out;

    @Before
    public void setUp()
    {
        formatter = new CassandraXMLJUnitResultFormatter();
        out = new ByteArrayOutputStream();
        formatter.setOutput(out);
    }

    private JUnitTest suiteWithCounts(long failures, long errors)
    {
        JUnitTest suite = new JUnitTest("org.apache.cassandra.SomeTest");
        Hashtable<String, String> props = new Hashtable<>();
        props.put("some.prop", "some.value");
        suite.setProperties(props);
        suite.setCounts(1, failures, errors, 0);
        suite.setRunTime(1000L);
        return suite;
    }

    private Document parseOutput() throws Exception
    {
        return DocumentBuilderFactory.newInstance().newDocumentBuilder().parse(
            new java.io.ByteArrayInputStream(out.toByteArray()));
    }

    @Test
    public void passingSuiteOmitsPropertiesAndSystemOut() throws Exception
    {
        JUnitTest suite = suiteWithCounts(0, 0);
        formatter.startTestSuite(suite);
        formatter.setSystemOutput("flood of console output");
        formatter.endTestSuite(suite);

        Element root = parseOutput().getDocumentElement();
        assertNull(root.getElementsByTagName("properties").item(0));
        assertNull(root.getElementsByTagName("system-out").item(0));
        // system-err is not gated (setSystemError is only called with content)
        assertNull(root.getElementsByTagName("system-err").item(0));
    }

    @Test
    public void failingSuiteIncludesPropertiesAndSystemOut() throws Exception
    {
        JUnitTest suite = suiteWithCounts(1, 0);
        formatter.startTestSuite(suite);
        formatter.setSystemOutput("console output to keep");
        formatter.endTestSuite(suite);

        Element root = parseOutput().getDocumentElement();
        NodeList properties = root.getElementsByTagName("properties");
        assertEquals(1, properties.getLength());
        assertEquals(1, ((Element) properties.item(0)).getElementsByTagName("property").getLength());

        NodeList systemOut = root.getElementsByTagName("system-out");
        assertEquals(1, systemOut.getLength());
        assertEquals("console output to keep", systemOut.item(0).getFirstChild().getNodeValue());
    }

    @Test
    public void errorSuiteIncludesPropertiesAndSystemOut() throws Exception
    {
        JUnitTest suite = suiteWithCounts(0, 1);
        formatter.startTestSuite(suite);
        formatter.setSystemOutput("console output to keep");
        formatter.endTestSuite(suite);

        Element root = parseOutput().getDocumentElement();
        assertEquals(1, root.getElementsByTagName("properties").getLength());
        assertEquals(1, root.getElementsByTagName("system-out").getLength());
    }
}
