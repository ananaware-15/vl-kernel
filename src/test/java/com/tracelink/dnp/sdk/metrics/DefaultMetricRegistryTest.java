package com.tracelink.dnp.sdk.metrics;

import com.tracelink.dnp.sdk.context.ModuleContext;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Tag;
import io.micrometer.core.instrument.Tags;
import io.vertx.micrometer.backends.BackendRegistries;
import org.apache.commons.lang3.tuple.Pair;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.Mockito;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.util.Optional;

import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.nullValue;
import static org.junit.Assert.assertThat;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
@PrepareForTest({BackendRegistries.class})
public class DefaultMetricRegistryTest {

    private static final String APP_ID = uuid();
    private static final String APP_NAME = "testApp";
    private static final String BUILD_NAME = "test-build-1.0.0";
    private static final String MODULE_NAME = DefaultMetricRegistryTest.class.getSimpleName();
    private static final String MANIFEST_ID = uuid();

    @Mock
    private MeterRegistry registry;

    private ModuleContext moduleContext;

    @Before
    public void beforeEach() {
        registry = PowerMockito.mock(MeterRegistry.class);

        PowerMockito.mockStatic(BackendRegistries.class);
        PowerMockito.when(BackendRegistries.getDefaultNow()).thenReturn(registry);

        moduleContext = ModuleContext.builder()
                .withApplicationId(APP_ID)
                .withAppName(APP_NAME)
                .withBuildName(BUILD_NAME)
                .withModuleName(MODULE_NAME)
                .withManifestId(MANIFEST_ID)
                .build();
    }

    @Test
    public void nameAndTagsTest() {
        DefaultMetricRegistry defaultMetricRegistry = DefaultMetricRegistry.instance(moduleContext);
        defaultMetricRegistry.timer(getClass(), "test", Pair.of("tag1", "val1"), Pair.of("tag2", "val2"));

        ArgumentCaptor<String> nameCaptor = ArgumentCaptor.forClass(String.class);
        ArgumentCaptor<Tags> tagsCaptor = ArgumentCaptor.forClass(Tags.class);
        Mockito.verify(registry).timer(nameCaptor.capture(), tagsCaptor.capture());

        String name = nameCaptor.getValue();
        assertThat(name, is("com.tracelink.dnp.sdk.metrics.DefaultMetricRegistryTest.test"));

        Tags tags = tagsCaptor.getValue();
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

        optionalTag = tags.stream().filter(tag -> tag.getKey().equals("moduleName")).findFirst();
        assertThat(optionalTag.isPresent(), is(true));
        assertThat(optionalTag.get().getValue(), is(MODULE_NAME));

        optionalTag = tags.stream().filter(tag -> tag.getKey().equals("manifestId")).findFirst();
        assertThat(optionalTag.isPresent(), is(true));
        assertThat(optionalTag.get().getValue(), is(MANIFEST_ID));

        optionalTag = tags.stream().filter(tag -> tag.getKey().equals("appVersionId")).findFirst();
        assertThat(optionalTag.isPresent(), is(true));
        assertThat(optionalTag.get().getValue(), is("-"));
    }
}
