package com.tracelink.dnp.sdk.utils;

import com.tracelink.dnp.sdk.context.ApplicationContext;
import com.tracelink.dnp.sdk.context.ModuleContext;
import org.junit.After;
import org.junit.BeforeClass;
import org.junit.Test;

import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;

public class ApplicationCollectionTest {

    @BeforeClass
    public static void beforeAll() {
        ApplicationCollection.clear();
    }

    @After
    public void afterEach() {
        ApplicationCollection.clear();
    }

    @Test
    public void testGet() {
        ModuleContext moduleContext = ModuleContext.builder()
                .withApplicationId(uuid())
                .withAppName(getClass().getSimpleName())
                .build();

        ApplicationContext context1 = ApplicationCollection.get(moduleContext);
        assertThat(context1, is(notNullValue()));
        assertThat(context1.getApplicationId(), is(moduleContext.getApplicationId()));
        assertThat(context1.getApplicationName(), is(moduleContext.getApplicationName()));
        assertThat(context1.getHealthCheckMonitor(), is(notNullValue()));
        assertThat(context1.isHealthy(), is(true));

        // Using the same module context should result in the same application context
        ApplicationContext context2 = ApplicationCollection.get(moduleContext);
        assertThat(context2, is(context1));
    }
}
