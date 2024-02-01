package com.tracelink.dnp.sdk.polyglot;

import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.metrics.MetricRegistry;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;
import static org.junit.Assert.assertThat;

public class PolyglotExecutorBuilderTest {

    private MetricRegistry metricRegistry;

    @Before
    public void beforeEach() {
        ModuleContext moduleContext = ModuleContext.builder()
                .withAppName(getClass().getName())
                .withModuleName(getClass().getSimpleName())
                .build();

        metricRegistry = new MetricRegistry(moduleContext);
    }

    @After
    public void afterEach() {
        metricRegistry.close();
    }

    @Test
    public void testBuild() {
        PolyglotExecutor executor = PolyglotExecutor.builder()
                .withLanguage(Language.JavaScript)
                .withMetricRegistry(metricRegistry)
                .build();
        assertThat(executor, is(notNullValue()));
    }

    @Test(expected = IllegalArgumentException.class)
    public void testBuildNoLanguage() {
        PolyglotExecutor.builder().build();
    }
}
