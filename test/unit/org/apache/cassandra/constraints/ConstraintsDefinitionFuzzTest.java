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

package org.apache.cassandra.constraints;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import org.junit.Test;

import accord.utils.RandomSource;

import org.apache.cassandra.constraints.ConstraintFuzzModel.Atom;
import org.apache.cassandra.constraints.ConstraintFuzzModel.Check;
import org.apache.cassandra.constraints.ConstraintFuzzModel.Domain;
import org.apache.cassandra.constraints.ConstraintFuzzModel.Metric;
import org.apache.cassandra.constraints.ConstraintFuzzModel.Verdict;
import org.apache.cassandra.cql3.ColumnIdentifier;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.schema.ColumnMetadata;

import static accord.utils.Property.qt;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.fail;

/**
 * Definition time property: whether a table with constraints on a column can be created is decided by the type of the
 * column and by the combination of constraints, as described in {@link ConstraintFuzzModel#verdict}.
 * <p>
 * It covers the satisfiability checks (a random mix of operators and terms, with terms repeated or unordered on
 * purpose), constraints that do not support the column type, terms that cannot be parsed or do not fit the type,
 * and the types and columns that cannot carry a constraint at all.
 * <p>
 * Where the implementation is known to disagree with the documentation (see the {@code CONSTRAINT_*} entries of
 * {@link org.apache.cassandra.cql3.KnownIssue}) the test requires the current behaviour, so that fixing an issue makes
 * it fail until the model is updated.
 */
public class ConstraintsDefinitionFuzzTest extends ConstraintFuzzTester
{
    private static final int EXAMPLES = 400;

    private static final String[] TYPES_WITHOUT_CONSTRAINT_SUPPORT = {
    "list<int>", "set<text>", "map<int, text>", "tuple<int, text>", "frozen<tuple<int, text>>"
    };

    /** a column definition (after "c") that has to be refused, whatever the constraints are combined with */
    private static final String[] REFUSED = {
    // the constraint does not apply to the type
    "text CHECK c > 1", "ascii CHECK c < 3", "boolean CHECK c != 1", "uuid CHECK c < 5", "blob CHECK c >= 0", "inet CHECK c = 1",
    "duration CHECK c > 1", "frozen<list<int>> CHECK c > 1",
    "text CHECK REGEXP() > 'a'", "text CHECK REGEXP() < 'a'", "text CHECK REGEXP() >= 'a'", "ascii CHECK REGEXP() <= 'a'",
    "int NOT NULL CHECK NOT NULL", "text NOT NULL CHECK LENGTH() > 1 AND NOT NULL",
    "int CHECK LENGTH() > 1", "double CHECK OCTET_LENGTH() < 4", "boolean CHECK LENGTH() = 1",
    "blob CHECK REGEXP() = 'a'", "int CHECK REGEXP() = 'a'", "int CHECK JSON()", "blob CHECK JSON()", "uuid CHECK JSON()",
    // the term does not parse, or does not fit
    "int CHECK c > 'abc'", "int CHECK c > 3.5", "date CHECK c > 'not a date'", "time CHECK c > 'not a time'",
    "tinyint CHECK c > 1000", "tinyint CHECK c < -129", "smallint CHECK c < -40000", "int CHECK c > 4294967296",
    "text CHECK LENGTH() > 'a'", "text CHECK LENGTH() > 1.5", "text CHECK REGEXP() = '*abc'", "text CHECK REGEXP() = '(a'",
    // functions that are not defined
    "text CHECK NOPE() > 1", "text CHECK LENGTH(1) > 1",
    // types that cannot carry a constraint
    "list<int> CHECK NOT NULL", "set<text> CHECK NOT NULL", "map<int, text> CHECK NOT NULL", "tuple<int, text> CHECK NOT NULL"
    };

    private static final String[] ACCEPTED = {
    "frozen<list<int>> CHECK NOT NULL", "frozen<set<text>> NOT NULL", "frozen<map<int, text>> CHECK NOT NULL",
    "timeuuid NOT NULL", "duration CHECK NOT NULL", "blob CHECK LENGTH() <= 16 AND OCTET_LENGTH() >= 0",
    "text CHECK LENGTH() < 10 AND OCTET_LENGTH() < 40 AND REGEXP() = '[a-z]+'"
    };

    /** a table definition and what is expected of it */
    private static final class Definition
    {
        final String create;
        final boolean accepted;
        final int constraints;
        final String description;
        /** one of these ('|' separated) must be in the message of the refusal, or null if any refusal will do */
        final String fragment;

        Definition(String column, boolean accepted, int constraints, String description)
        {
            this(column, accepted, constraints, description, null);
        }

        Definition(String column, boolean accepted, int constraints, String description, String fragment)
        {
            this.create = "CREATE TABLE %s (pk int PRIMARY KEY, c " + column + ')';
            this.accepted = accepted;
            this.constraints = constraints;
            this.description = description;
            this.fragment = fragment;
        }

        Definition(String create, boolean accepted, String description)
        {
            this.create = create;
            this.accepted = accepted;
            this.constraints = -1;
            this.description = description;
            this.fragment = null;
        }
    }

    @Test
    public void definitionsAreAcceptedOrRefusedAsDocumented()
    {
        qt().withExamples(EXAMPLES).check(rs -> {
            Definition definition = randomDefinition(rs);
            try
            {
                createTableMayThrow(definition.create);
                if (!definition.accepted)
                    fail("The definition should have been refused: " + definition.description);

                ColumnMetadata column = org.apache.cassandra.schema.Schema.instance.getTableMetadata(KEYSPACE, currentTable()).getColumn(ColumnIdentifier.getInterned("c", false));
                assertNotNull(column);
                if (definition.constraints >= 0)
                    assertEquals(definition.description, definition.constraints, column.getColumnConstraints().getConstraints().size());
            }
            catch (InvalidRequestException e)
            {
                if (definition.accepted)
                    throw new AssertionError("The definition should have been accepted: " + definition.description + "\n" + definition.create, e);
                String message = String.valueOf(e.getMessage());
                if (definition.fragment != null && Arrays.stream(definition.fragment.split("\\|")).noneMatch(message::contains))
                    throw new AssertionError("The definition was refused for another reason than " + definition.fragment + ": '" + message + "'\n" + definition.description + "\n" + definition.create, e);
            }
            catch (Throwable e)
            {
                throw new AssertionError(definition.description + "\n" + definition.create, e);
            }
        });
    }

    private Definition randomDefinition(RandomSource rs)
    {
        int kind = rs.nextInt(20);
        if (kind < 8)
            return scalar(rs);
        if (kind < 13)
            return metrics(rs);
        if (kind < 15)
            return stringConstraints(rs);
        if (kind < 17)
            return new Definition(REFUSED[rs.nextInt(REFUSED.length)], false, 0, "refused by type or term");
        if (kind < 18)
            return new Definition(ACCEPTED[rs.nextInt(ACCEPTED.length)], true, -1, "supported");
        if (kind < 19)
            return notNullOnKey(rs);
        return new Definition(TYPES_WITHOUT_CONSTRAINT_SUPPORT[rs.nextInt(TYPES_WITHOUT_CONSTRAINT_SUPPORT.length)] + " CHECK NOT NULL", false, 0, "type without constraint support");
    }

    private Definition scalar(RandomSource rs)
    {
        Domain domain = ConstraintFuzzModel.SCALAR_DOMAINS.get(rs.nextInt(ConstraintFuzzModel.SCALAR_DOMAINS.size()));
        List<Atom> atoms = ConstraintFuzzModel.arbitraryAtoms(rs, domain, rs.nextInt(1, 4));
        Verdict verdict = ConstraintFuzzModel.verdict(atoms, domain);
        List<String> clauses = new ArrayList<>();
        for (Check check : ConstraintFuzzModel.scalarChecks(atoms))
            clauses.add(check.cql(domain, "c"));
        return new Definition(domain.cqlType + " CHECK " + String.join(" AND ", clauses), verdict.actual, atoms.size(),
                              describe(domain.cqlType, ConstraintFuzzModel.describe(atoms, domain), verdict), verdict.fragment);
    }

    private Definition metrics(RandomSource rs)
    {
        Domain domain = ConstraintFuzzModel.TEXT_DOMAINS.get(rs.nextInt(ConstraintFuzzModel.TEXT_DOMAINS.size()));
        // LENGTH() and OCTET_LENGTH() are separate families, each one is checked on its own. At most one of them gets arbitrary
        // atoms, the other (if it is there) gets legal ones, so that a refusal can be attributed to a family
        List<Metric> metrics = new ArrayList<>(List.of(Metric.values()));
        if (rs.nextBoolean())
            metrics.remove(rs.nextInt(metrics.size()));
        Metric arbitrary = metrics.get(rs.nextInt(metrics.size()));

        List<Check> checks = new ArrayList<>();
        Verdict verdict = null;
        String description = domain.cqlType;
        for (Metric metric : metrics)
        {
            List<Atom> atoms = metric == arbitrary
                               ? ConstraintFuzzModel.arbitraryAtoms(rs, ConstraintFuzzModel.LENGTH_TERMS, rs.nextInt(1, 4))
                               : ConstraintFuzzModel.legalAtoms(rs, ConstraintFuzzModel.LENGTH_TERMS);
            Verdict v = ConstraintFuzzModel.verdict(atoms, ConstraintFuzzModel.LENGTH_TERMS);
            if (metric == arbitrary)
                verdict = v;
            description += ' ' + describe(metric.function, ConstraintFuzzModel.describe(atoms, ConstraintFuzzModel.LENGTH_TERMS), v);
            checks.addAll(ConstraintFuzzModel.metricChecks(metric, atoms));
        }
        List<String> clauses = new ArrayList<>();
        for (Check check : checks)
            clauses.add(check.cql(domain, "c"));
        return new Definition(domain.cqlType + " CHECK " + String.join(" AND ", clauses), verdict.actual, checks.size(), description, verdict.fragment);
    }

    /** REGEXP() and JSON() on top of each other and of the length constraints, which is all legal */
    private Definition stringConstraints(RandomSource rs)
    {
        Domain domain = ConstraintFuzzModel.STRING_DOMAINS.get(rs.nextInt(ConstraintFuzzModel.STRING_DOMAINS.size()));
        List<Check> checks = new ArrayList<>();
        if (rs.nextBoolean())
            checks.add(new ConstraintFuzzModel.RegexCheck(ConstraintFuzzModel.REGEXES.get(rs.nextInt(ConstraintFuzzModel.REGEXES.size())), rs.nextBoolean() ? ConstraintFuzzModel.Op.EQ : ConstraintFuzzModel.Op.NEQ));
        if (rs.nextBoolean())
            checks.add(new ConstraintFuzzModel.JsonCheck());
        if (rs.nextBoolean())
            checks.addAll(ConstraintFuzzModel.metricChecks(rs.nextBoolean() ? Metric.LENGTH : Metric.OCTET_LENGTH, List.of(new Atom(ConstraintFuzzModel.Op.LT, (long) rs.nextInt(1, 16)))));
        if (rs.nextBoolean())
            checks.add(new ConstraintFuzzModel.NotNullCheck(false));
        if (checks.isEmpty())
            checks.add(new ConstraintFuzzModel.JsonCheck());
        List<String> clauses = new ArrayList<>();
        for (Check check : checks)
            clauses.add(check.cql(domain, "c"));
        return new Definition(domain.cqlType + " CHECK " + String.join(" AND ", clauses), true, checks.size(), "string constraints");
    }

    /** NOT NULL makes no sense on a primary key column, which can never be null */
    private Definition notNullOnKey(RandomSource rs)
    {
        String pk = rs.nextBoolean() ? "pk int NOT NULL" : "pk int CHECK NOT NULL";
        String ck = rs.nextBoolean() ? "ck int NOT NULL" : "ck int CHECK NOT NULL";
        if (rs.nextBoolean())
            return new Definition("CREATE TABLE %s (" + pk + ", ck int, c int, PRIMARY KEY (pk, ck))", false, "NOT NULL on the partition key");
        return new Definition("CREATE TABLE %s (pk int, " + ck + ", c int, PRIMARY KEY (pk, ck))", false, "NOT NULL on a clustering column");
    }

    private static String describe(String family, String atoms, Verdict verdict)
    {
        return family + ' ' + atoms + " -> spec " + (verdict.spec ? "accepts" : "refuses") + ", implementation " + (verdict.actual ? "accepts" : "refuses")
               + " (" + verdict.reason + (verdict.issue == null ? "" : ", " + verdict.issue) + ')';
    }
}
