package com.tracelink.dnp.sdk.models.moduledef;

import com.google.common.collect.Lists;
import org.junit.Test;

import java.util.Comparator;
import java.util.List;
import java.util.stream.Collectors;

import static org.junit.Assert.assertEquals;

public class ApplicationStartupPriorityTest {

    @Test
    public void testFromValue() {
        assertEquals(ApplicationStartupPriority.CRITICAL, ApplicationStartupPriority.fromValue("Critical"));
        assertEquals(ApplicationStartupPriority.HIGH, ApplicationStartupPriority.fromValue("High"));
        assertEquals(ApplicationStartupPriority.MEDIUM, ApplicationStartupPriority.fromValue("Medium"));
        assertEquals(ApplicationStartupPriority.LOW, ApplicationStartupPriority.fromValue("low"));
        assertEquals(ApplicationStartupPriority.NO_PRIORITY, ApplicationStartupPriority.fromValue("no_priority"));
        assertEquals(ApplicationStartupPriority.NO_PRIORITY, ApplicationStartupPriority.fromValue("not_a_valid_value"));
        assertEquals(ApplicationStartupPriority.NO_PRIORITY, ApplicationStartupPriority.fromValue(null));
        assertEquals(ApplicationStartupPriority.NO_PRIORITY, ApplicationStartupPriority.fromValue(""));
    }

    @Test
    public void testSort() {
        List<SortHelper> helpers = Lists.newArrayList(
                new SortHelper(0, ApplicationStartupPriority.HIGH),
                new SortHelper(1, ApplicationStartupPriority.NO_PRIORITY),
                new SortHelper(2, ApplicationStartupPriority.LOW),
                new SortHelper(3, ApplicationStartupPriority.NO_PRIORITY),
                new SortHelper(4, ApplicationStartupPriority.MEDIUM),
                new SortHelper(5, ApplicationStartupPriority.CRITICAL),
                new SortHelper(6, ApplicationStartupPriority.LOW),
                new SortHelper(7, ApplicationStartupPriority.CRITICAL));

        List<SortHelper> sorted = helpers.stream()
                .sorted(Comparator.comparing(SortHelper::getPriority))
                .collect(Collectors.toList());

        ApplicationStartupPriority expected = ApplicationStartupPriority.CRITICAL;
        for (SortHelper helper : sorted) {
            if (helper.getPriority() != expected) {
                int nextExpectedOrdinal = expected.ordinal() + 1;
                expected = ApplicationStartupPriority.values()[nextExpectedOrdinal];
            }
            assertEquals(expected, helper.getPriority());
        }
    }

    @SuppressWarnings("unused")
    private static class SortHelper {
        private final int index;
        private final ApplicationStartupPriority priority;

        public SortHelper(int index, ApplicationStartupPriority priority) {
            this.index = index;
            this.priority = priority;
        }

        public int getIndex() {
            return index;
        }

        public ApplicationStartupPriority getPriority() {
            return priority;
        }
    }
}
