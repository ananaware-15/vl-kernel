package com.tracelink.dnp.sdk.polyglot;

import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.metrics.MetricRegistry;
import com.tracelink.dnp.sdk.utils.ModuleCollection;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;
import static org.junit.Assert.assertThat;

public class PolyglotExecutorBuilderTest {

    private ModuleContext moduleContext;

    @Before
    public void beforeEach() {
        this.moduleContext = ModuleContext.builder()
                .withAppName(getClass().getName())
                .withModuleName(getClass().getSimpleName())
                .build();

        MetricRegistry metricRegistry = new MetricRegistry(moduleContext);
        ModuleCollection.addItems(moduleContext, metricRegistry);
    }

    @After
    public void afterEach() {
        ModuleCollection.removeAll(moduleContext);
    }

    @Test
    public void testBuild() {
        PolyglotExecutor executor = PolyglotExecutor.builder()
                .withLanguage(Language.JavaScript)
                .withModuleContext(moduleContext)
                .build();
        assertThat(executor, is(notNullValue()));
    }

    @Test(expected = IllegalArgumentException.class)
    public void testBuildNoLanguage() {
        PolyglotExecutor.builder().build();
    }
}
