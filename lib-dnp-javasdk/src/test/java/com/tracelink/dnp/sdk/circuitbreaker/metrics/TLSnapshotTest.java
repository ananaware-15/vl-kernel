package com.tracelink.dnp.sdk.circuitbreaker.metrics;

import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import java.time.Duration;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.blankOrNullString;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;

public class TLSnapshotTest {

    @BeforeClass
    public static void before() {
        System.out.println("*************************************************************");
        System.out.println("**** Begin Test " + TLSnapshotTest.class.getSimpleName());
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
    }

    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.println("**** End Test " + TLSnapshotTest.class.getSimpleName());
        System.out.println("*************************************************************");
    }

    @Test
    public void testEmpty() {
        TLSnapshot snapshot = TLSnapshot.builder()
                .withSuccessfulCalls(0)
                .withSlowSuccessfulCalls(0)
                .withFailedCalls(0)
                .withSlowFailedCalls(0)
                .withDurationInMillis(0)
                .build();

        System.out.println(">>> " + snapshot);
        assertThat(snapshot.getTotalDuration(), is(Duration.ZERO));
        assertThat(snapshot.getAverageDuration(), is(Duration.ZERO));
        assertThat(snapshot.getTotalNumberOfSlowCalls(), is(0L));
        assertThat(snapshot.getNumberOfSlowSuccessfulCalls(), is(0L));
        assertThat(snapshot.getNumberOfSlowFailedCalls(), is(0L));
        assertThat(snapshot.getSlowCallRate(), is(0.0));
        assertThat(snapshot.getNumberOfSuccessfulCalls(), is(0L));
        assertThat(snapshot.getNumberOfFailedCalls(), is(0L));
        assertThat(snapshot.getTotalNumberOfCalls(), is(0L));
        assertThat(snapshot.getFailureRate(), is(0.0));
        assertThat(snapshot.toString(), is(not(blankOrNullString())));
    }

    @Test
    public void testWithData() {
        long successfulCalls = 100;
        long slowSuccessfulCalls = 20;
        long failedCalls = 50;
        long slowFailedCalls = 10;
        long durationInMillis = 3000;

        long totalSlowCalls = slowSuccessfulCalls + slowFailedCalls;
        long totalCalls = successfulCalls + failedCalls;

        TLSnapshot snapshot = TLSnapshot.builder()
                .withSuccessfulCalls(successfulCalls)
                .withSlowSuccessfulCalls(slowSuccessfulCalls)
                .withFailedCalls(failedCalls)
                .withSlowFailedCalls(slowFailedCalls)
                .withDurationInMillis(durationInMillis)
                .build();

        System.out.println(">>> " + snapshot);
        assertThat(snapshot.getTotalDuration(), is(Duration.ofMillis(durationInMillis)));
        assertThat(snapshot.getAverageDuration(), is(Duration.ofMillis(durationInMillis / totalCalls)));
        assertThat(snapshot.getTotalNumberOfSlowCalls(), is(totalSlowCalls));
        assertThat(snapshot.getNumberOfSlowSuccessfulCalls(), is(slowSuccessfulCalls));
        assertThat(snapshot.getNumberOfSlowFailedCalls(), is(slowFailedCalls));
        assertThat(snapshot.getSlowCallRate(), is(totalSlowCalls * 100.0 / totalCalls));
        assertThat(snapshot.getNumberOfSuccessfulCalls(), is(successfulCalls));
        assertThat(snapshot.getNumberOfFailedCalls(), is(failedCalls));
        assertThat(snapshot.getTotalNumberOfCalls(), is(totalCalls));
        assertThat(snapshot.getFailureRate(), is(failedCalls * 100.0 / totalCalls));
        assertThat(snapshot.toString(), is(not(blankOrNullString())));
    }
}
