package com.tracelink.dnp.sdk.metrics;

import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.utils.TestUtils;
import io.micrometer.core.instrument.Meter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Tag;
import io.vertx.micrometer.backends.BackendRegistries;
import org.apache.commons.lang3.tuple.Pair;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.mockito.Mock;
import org.mockito.Mockito;

import java.util.List;
import java.util.Optional;

import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.hamcrest.Matchers.is;
import static org.junit.Assert.assertThat;

public class DefaultMetricRegistryTest {

    private static final String APP_ID = uuid();
    private static final String APP_NAME = "testApp";
    private static final String BUILD_NAME = "test-build-1.0.0";
    private static final String MODULE_NAME = DefaultMetricRegistryTest.class.getSimpleName();
    private static final String MANIFEST_ID = uuid();

    @Mock
    private MeterRegistry meterRegistry;

    private ModuleContext moduleContext;

    @BeforeClass
    public static void beforeAll() {
        System.out.println("*************************************************************");
        System.out.println("**** Begin Test " + DefaultMetricRegistryTest.class.getSimpleName());
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");

        TestUtils.setupMicrometerMetrics();
    }

    @AfterClass
    public static void afterAll() {
        System.out.println("*************************************************************");
        System.out.println("**** End Test " + DefaultMetricRegistryTest.class.getSimpleName());
        System.out.println("*************************************************************");
    }

    @Before
    public void beforeEach() {
        meterRegistry = Mockito.spy(BackendRegistries.getDefaultNow());

        moduleContext = ModuleContext.builder()
                .withApplicationId(APP_ID)
                .withAppName(APP_NAME)
                .withBuildName(BUILD_NAME)
                .withModuleName(MODULE_NAME)
                .withManifestId(MANIFEST_ID)
                .build();
    }

    @After
    public void afterEach() {
        DefaultMetricRegistry.instance(moduleContext).removeAll();
    }


    @Test
    public void nameAndTagsTest() {
        DefaultMetricRegistry defaultMetricRegistry = DefaultMetricRegistry.instance(moduleContext);
        defaultMetricRegistry.timer(getClass(), "test", Pair.of("tag1", "val1"), Pair.of("tag2", "val2"));

        List<Meter> meters = meterRegistry.getMeters();
        assertThat(meters.size(), is(1));

        Meter.Id meterId = meters.get(0).getId();
        assertThat(meterId.getName(), is("com.tracelink.dnp.sdk.metrics.DefaultMetricRegistryTest.test"));

        List<Tag> tags = meterId.getTags();
        assertThat(tags.size(), is(7));

        Optional<Tag> optionalTag = tags.stream().filter(tag -> tag.getKey().equals("tag1")).findFirst();
        assertThat(optionalTag.isPresent(), is(true));
        assertThat(optionalTag.get().getValue(), is("val1"));

        optionalTag = tags.stream().filter(tag -> tag.getKey().equals("tag2")).findFirst();
        assertThat(optionalTag.isPresent(), is(true));
        assertThat(optionalTag.get().getValue(), is("val2"));

        optionalTag = tags.stream().filter(tag -> tag.getKey().equals("applicationId")).findFirst();
        assertThat(optionalTag.isPresent(), is(true));
        assertThat(optionalTag.get().getValue(), is(APP_ID));

        optionalTag = tags.stream().filter(tag -> tag.getKey().equals("applicationName")).findFirst();
        assertThat(optionalTag.isPresent(), is(true));
        assertThat(optionalTag.get().getValue(), is(APP_NAME));

        optionalTag = tags.stream().filter(tag -> tag.getKey().equals("buildName")).findFirst();
        assertThat(optionalTag.isPresent(), is(true));
        assertThat(optionalTag.get().getValue(), is(BUILD_NAME));

        optionalTag = tags.stream().filter(tag -> tag.getKey().equals("moduleName")).findFirst();
        assertThat(optionalTag.isPresent(), is(true));
        assertThat(optionalTag.get().getValue(), is(MODULE_NAME));

        optionalTag = tags.stream().filter(tag -> tag.getKey().equals("manifestId")).findFirst();
        assertThat(optionalTag.isPresent(), is(true));
        assertThat(optionalTag.get().getValue(), is(MANIFEST_ID));
    }

    @Test
    public void testRemoveAll() {
        DefaultMetricRegistry defaultMetricRegistry = DefaultMetricRegistry.instance(moduleContext);

        String metricName1 = "testRemoveAll1";
        String metricName2 = "testRemoveAll2";

        // Add a couple metrics
        defaultMetricRegistry.counter(DefaultMetricRegistryTest.class, metricName1);
        defaultMetricRegistry.counter(DefaultMetricRegistryTest.class, metricName2);

        // Metric should be present
        List<Meter> meters = meterRegistry.getMeters();
        assertThat(meters.size(), is(2));

        // Remove all metrics from registry
        defaultMetricRegistry.removeAll();

        // Ensure all metrics are removed from registry
        meters = meterRegistry.getMeters();
        assertThat(meters.size(), is(0));
    }

    @Test
    public void testRemoveById() {
        DefaultMetricRegistry defaultMetricRegistry = DefaultMetricRegistry.instance(moduleContext);

        String metricName = "testRemoveByIdCounter";
        String metricName2 = "testRemoveByIdGauge";

        defaultMetricRegistry.counter(DefaultMetricRegistry.class, metricName);
        defaultMetricRegistry.gauge(DefaultMetricRegistry.class, metricName2, metricName2, Double::parseDouble);

        List<Meter> meters = meterRegistry.getMeters();
        assertThat(meters.size(), is(2));

        defaultMetricRegistry.removeByMeterId(DefaultMetricRegistry.class, metricName, List.of(), Meter.Type.COUNTER);

        meters = meterRegistry.getMeters();
        assertThat(meters.size(), is(1));

        defaultMetricRegistry.removeByMeterId(DefaultMetricRegistry.class, metricName2, List.of(), Meter.Type.GAUGE);

        meters = meterRegistry.getMeters();
        assertThat(meters.size(), is(0));
    }
}
