/*
 * From jamm (https://github.com/jbellis/jamm), modified for Apache Cassandra.
 */
package org.github.jamm.strategies;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import org.junit.BeforeClass;
import org.junit.Test;

import org.github.jamm.MemoryMeter.Guess;

import static org.github.jamm.MemoryMeter.Guess.INSTRUMENTATION;
import static org.github.jamm.MemoryMeter.Guess.INSTRUMENTATION_AND_SPECIFICATION;
import static org.github.jamm.MemoryMeter.Guess.SPECIFICATION;
import static org.github.jamm.MemoryMeter.Guess.UNSAFE;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotSame;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

public class MemoryMeterStrategiesTest {

    @BeforeClass
    public static void logInfoAtStartup() {
        System.setProperty("org.github.jamm.strategies.LogInfoAtStartup", "true");
    }

    @Test
    public void testInvalidEmptyGuessList() {
        MemoryMeterStrategies strategies = MemoryMeterStrategies.getInstance();
        assertTrue(strategies.hasInstrumentation());
        assertTrue(strategies.hasUnsafe());

        List<Guess> guesses = new ArrayList<>();
        try {
            strategies.getStrategy(guesses);
            fail();
        } catch (IllegalArgumentException e) {
            assertEquals("The guessList argument is empty", e.getMessage());
        }

        guesses = Arrays.asList(INSTRUMENTATION, UNSAFE, SPECIFICATION);
        assertTrue(strategies.getStrategy(guesses) instanceof InstrumentationStrategy);

        guesses = Arrays.asList(INSTRUMENTATION_AND_SPECIFICATION, UNSAFE, SPECIFICATION);
        assertTrue(strategies.getStrategy(guesses) instanceof InstrumentationAndSpecStrategy);

        guesses = Arrays.asList(UNSAFE, INSTRUMENTATION);
        assertInvalidOrder(strategies, guesses);

        guesses = Arrays.asList(UNSAFE, INSTRUMENTATION_AND_SPECIFICATION);
        assertInvalidOrder(strategies, guesses);

        guesses = Arrays.asList(SPECIFICATION, INSTRUMENTATION);
        assertInvalidOrder(strategies, guesses);

        guesses = Arrays.asList(SPECIFICATION, INSTRUMENTATION_AND_SPECIFICATION);
        assertInvalidOrder(strategies, guesses);

        guesses = Arrays.asList(SPECIFICATION, UNSAFE);
        assertInvalidOrder(strategies, guesses);

        guesses = Arrays.asList(INSTRUMENTATION_AND_SPECIFICATION, INSTRUMENTATION);
        assertInvalidOrder(strategies, guesses);
    }

    @Test
    public void testSpecificationDoesNotUseUnsafe() {
        assertTrue(UNSAFE.requireUnsafe());
        assertFalse(SPECIFICATION.requireUnsafe());
        assertFalse(SPECIFICATION.requireInstrumentation());

        MemoryMeterStrategies strategies = MemoryMeterStrategies.getInstance();
        assertNotSame(strategies.getStrategy(Arrays.asList(UNSAFE)), strategies.getStrategy(Arrays.asList(SPECIFICATION)));
    }

    private void assertInvalidOrder(MemoryMeterStrategies strategies, List<Guess> guesses) {
        try {
            strategies.getStrategy(guesses);
            fail();
        } catch (IllegalArgumentException e) {
            assertTrue(true);
        }
    }
}
