package com.tracelink.dnp.sdk.metrics;

import com.tracelink.dnp.sdk.utils.TestUtils;
import io.micrometer.core.instrument.DistributionSummary;
import io.micrometer.core.instrument.Meter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Tag;
import io.micrometer.core.instrument.Tags;
import io.micrometer.core.instrument.Timer;
import io.vertx.micrometer.backends.BackendRegistries;
import org.apache.commons.lang3.StringUtils;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.mockito.Mockito;

import java.util.List;
import java.util.Map;

import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;
import static org.junit.Assert.assertTrue;

public class MeterBuilderTest {

    private MeterRegistry meterRegistry;

    @BeforeClass
    public static void beforeAll() {
        System.out.println("*************************************************************");
        System.out.println("**** Begin Test " + MeterBuilderTest.class.getSimpleName());
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");

        TestUtils.setupMicrometerMetrics();
    }

    @AfterClass
    public static void afterAll() {
        System.out.println("*************************************************************");
        System.out.println("**** End Test " + MeterBuilderTest.class.getSimpleName());
        System.out.println("*************************************************************");
    }

    @Before
    public void beforeEach() {
        meterRegistry = Mockito.spy(BackendRegistries.getDefaultNow());
    }

    @After
    public void afterEach() {
        meterRegistry.clear();
    }

    @Test
    public void testBuildSummary() {
        String name = "testBuildSummary";
        Map<String, String> tags = Map.of("tag1", uuid(), "tag2", uuid());

        DistributionSummary summary = MeterBuilder.buildSummary(meterRegistry, name, makeTags(tags));
        assertThat(summary, is(notNullValue()));

        verifyMeter(name, tags);
    }

    @Test
    public void testBuildTimer() {
        String name = "testBuildTimer";
        Map<String, String> tags = Map.of("tag1", uuid(), "tag2", uuid());

        Timer timer = MeterBuilder.buildTimer(meterRegistry, name, makeTags(tags));
        assertThat(timer, is(notNullValue()));

        verifyMeter(name, tags);
    }

    private Tags makeTags(Map<String, String> tags) {
        Tags theTags = Tags.empty();

        for (Map.Entry<String, String> entry : tags.entrySet()) {
            if (StringUtils.isNotEmpty(entry.getKey())) {
                theTags = theTags.and(entry.getKey(), StringUtils.defaultString(entry.getValue()));
            }
        }

        return theTags;
    }

    private void verifyMeter(String name, Map<String, String> tags) {
        List<Meter> meters = meterRegistry.getMeters();
        assertThat(meters.size(), is(1));

        Meter.Id meterId = meters.get(0).getId();
        assertThat(meterId.getName(), is(name));

        List<Tag> meterIdTags = meterId.getTags();
        assertThat(meterIdTags.size(), is(tags.size()));
        meterIdTags.forEach(tag -> {
            assertTrue(tags.containsKey(tag.getKey()));
            assertThat(tags.get(tag.getKey()), is(tag.getValue()));
        });
    }
}
