package com.tracelink.dnp.sdk.metrics;

import com.tracelink.dnp.sdk.context.ModuleContext;
import io.micrometer.core.instrument.Meter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Tag;
import io.micrometer.core.instrument.Tags;
import io.vertx.micrometer.MicrometerMetricsOptions;
import io.vertx.micrometer.backends.BackendRegistries;
import org.apache.commons.compress.utils.Lists;
import org.apache.commons.lang3.tuple.Pair;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;

import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.nullValue;
import static org.junit.Assert.assertThat;

public class MetricRegistryTest {

    private static final String APP_ID = uuid();
    private static final String APP_NAME = "unittest";
    private static final String BUILD_NAME = "mainline-unittest-1.0.0";
    private static final String MODULE_NAME = MetricRegistryTest.class.getSimpleName();
    private static final String MANIFEST_ID = uuid();
    private static ModuleContext moduleContext;
    private final List<MetricRegistry> metricRegistries = Lists.newArrayList();
    private MeterRegistry meterRegistry;

    @BeforeClass
    public static void beforeAll() {
        System.out.println("*************************************************************");
        System.out.println("**** Begin Test " + MetricRegistryTest.class.getSimpleName());
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");

        MicrometerMetricsOptions options = new MicrometerMetricsOptions();
        BackendRegistries.setupBackend(options);

        moduleContext = createModuleContext(MANIFEST_ID);
    }

    @AfterClass
    public static void afterAll() {
        System.out.println("*************************************************************");
        System.out.println("**** End Test " + MetricRegistryTest.class.getSimpleName());
        System.out.println("*************************************************************");
    }

    @Before
    public void beforeEach() {
        meterRegistry = Mockito.spy(BackendRegistries.getDefaultNow());
    }

    @After
    public void afterEach() {
        metricRegistries.forEach(MetricRegistry::close);
        metricRegistries.clear();

        List<Meter> meters = meterRegistry.getMeters();
        if (meters.size() > 0) {
            System.out.println("**** Not all meters were deleted");
            meters.forEach(meter -> System.out.println(">> " + meter.getId().getName()));
        }
        assertThat(meters.size(), is(0));
    }

    @Test
    public void testNameAndTagsVarargs() {
        String metricName = "testNameAndTagsVarargs";

        MetricRegistry registry = createMetricRegistry(moduleContext);
        registry.counter(metricName, Pair.of("tag1", "val1"), Pair.of("tag2", "val2"));

        ArgumentCaptor<String> nameCaptor = ArgumentCaptor.forClass(String.class);
        ArgumentCaptor<Tags> tagsCaptor = ArgumentCaptor.forClass(Tags.class);
        Mockito.verify(meterRegistry).counter(nameCaptor.capture(), tagsCaptor.capture());

        String name = nameCaptor.getValue();
        assertThat(name, is(APP_NAME + "." + MODULE_NAME + "." + metricName));

        assertTags(tagsCaptor.getValue());
    }

    @Test
    public void testNameAndTagsList() {
        String metricName = "testNameAndTagsList";
        List<Pair<String, String>> tags = Arrays.asList(Pair.of("tag1", "val1"), Pair.of("tag2", "val2"));

        MetricRegistry registry = createMetricRegistry(moduleContext);
        registry.counter(metricName, tags);

        ArgumentCaptor<String> nameCaptor = ArgumentCaptor.forClass(String.class);
        ArgumentCaptor<Tags> tagsCaptor = ArgumentCaptor.forClass(Tags.class);
        Mockito.verify(meterRegistry).counter(nameCaptor.capture(), tagsCaptor.capture());

        String name = nameCaptor.getValue();
        assertThat(name, is(APP_NAME + "." + MODULE_NAME + "." + metricName));

        assertTags(tagsCaptor.getValue());
    }

    @Test
    public void testNameAndTagsMap() {
        String metricName = "testNameAndTagsMap";
        Map<String, String> tags = Map.of("tag1", "val1", "tag2", "val2");

        MetricRegistry registry = createMetricRegistry(moduleContext);
        registry.counter(metricName, tags);

        ArgumentCaptor<String> nameCaptor = ArgumentCaptor.forClass(String.class);
        ArgumentCaptor<Tags> tagsCaptor = ArgumentCaptor.forClass(Tags.class);
        Mockito.verify(meterRegistry).counter(nameCaptor.capture(), tagsCaptor.capture());

        String name = nameCaptor.getValue();
        assertThat(name, is(APP_NAME + "." + MODULE_NAME + "." + metricName));

        assertTags(tagsCaptor.getValue());
    }

    @Test
    public void testNameAndTagsNoContext() {
        String metricName = "testNameAndTagsNoContext";

        MetricRegistry registry = createMetricRegistry();
        registry.counter(metricName);

        ArgumentCaptor<String> nameCaptor = ArgumentCaptor.forClass(String.class);
        ArgumentCaptor<Tags> tagsCaptor = ArgumentCaptor.forClass(Tags.class);
        Mockito.verify(meterRegistry).counter(nameCaptor.capture(), tagsCaptor.capture());

        String name = nameCaptor.getValue();
        assertThat(name, is("opus.runtime." + metricName));

        Tags tags = tagsCaptor.getValue();
        assertThat(tags, is(not(nullValue())));
        assertThat(tags.stream().count(), is(1L));

        Optional<Tag> optionalTag = tags.stream().filter(tag -> tag.getKey().equals("sdkVersion")).findFirst();
        assertThat(optionalTag.isPresent(), is(true));
    }

    @Test
    public void testClose() {
        String metricName = "testClose";
        String manifestId = uuid();

        // Create two registries with a counter of the same name
        MetricRegistry registry0 = createMetricRegistry(moduleContext);
        MetricRegistry registry1 = createMetricRegistry(createModuleContext(manifestId));

        registry0.counter(metricName);
        registry1.counter(metricName);

        // Now close registry0
        registry0.close();

        // Metric for registry1 should still exist
        List<Meter> meters = meterRegistry.getMeters();
        assertThat(meters.size(), is(1));

        Meter.Id meterId = meters.get(0).getId();
        assertThat(meterId.getName(),
                is(String.format("%s.%s.%s", moduleContext.getAppName(), moduleContext.getModuleName(), metricName)));

        Optional<Tag> manifestIdTag =
                meterId.getTags().stream().filter(tag -> tag.getKey().equals("manifestId")).findFirst();
        assertThat(manifestIdTag.isPresent(), is(true));
        assertThat(manifestIdTag.get().getValue(), is(manifestId));
    }

    @Test
    public void testRemoveAll() {
        String metricNameRoot = "testRemoveAll.";
        String metricNameBase0 = metricNameRoot + "metrics0.";
        String metricNameBase1 = metricNameRoot + "metrics1.";
        String metricName0 = metricNameBase0 + "counter";
        String metricName1 = metricNameBase1 + "counter";

        MetricRegistry registry = createMetricRegistry(moduleContext);
        registry.counter(metricName0);
        registry.counter(metricName1);

        // Both metrics should exist
        List<Meter> meters = meterRegistry.getMeters();
        assertThat(meters.size(), is(2));

        // Remove the first metric
        registry.removeAll(metricNameBase0);

        // Only 1 metric should exist
        meters = meterRegistry.getMeters();
        assertThat(meters.size(), is(1));
        assertThat(meters.get(0).getId().getName(),
                is(String.format("%s.%s.%s", moduleContext.getAppName(), moduleContext.getModuleName(), metricName1)));
    }

    private void assertTags(Tags tags) {
        assertThat(tags, is(not(nullValue())));
        assertThat(tags.stream().count(), is(8L));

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

        optionalTag = tags.stream().filter(tag -> tag.getKey().equals("manifestId")).findFirst();
        assertThat(optionalTag.isPresent(), is(true));
        assertThat(optionalTag.get().getValue(), is(MANIFEST_ID));

        optionalTag = tags.stream().filter(tag -> tag.getKey().equals("moduleName")).findFirst();
        assertThat(optionalTag.isPresent(), is(true));
        assertThat(optionalTag.get().getValue(), is(MODULE_NAME));

        optionalTag = tags.stream().filter(tag -> tag.getKey().equals("sdkVersion")).findFirst();
        assertThat(optionalTag.isPresent(), is(true));
    }

    private MetricRegistry createMetricRegistry() {
        return createMetricRegistry(null);
    }

    private MetricRegistry createMetricRegistry(ModuleContext moduleContext) {
        MetricRegistry registry = Objects.nonNull(moduleContext)
                ? new MetricRegistry(moduleContext, meterRegistry)
                : new MetricRegistry(meterRegistry);
        metricRegistries.add(registry);
        return registry;
    }

    private static ModuleContext createModuleContext(String manifestId) {
        return ModuleContext.builder()
                .withApplicationId(APP_ID)
                .withAppName(APP_NAME)
                .withBuildName(BUILD_NAME)
                .withModuleName(MODULE_NAME)
                .withManifestId(manifestId)
                .build();
    }
}
