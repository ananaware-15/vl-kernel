package com.tracelink.dnp.sdk.config;

import org.junit.Before;
import org.junit.Test;

import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.hamcrest.Matchers.is;
import static org.junit.Assert.assertThat;
import static org.junit.Assert.assertTrue;


public class ModuleConfigMonitorTest {

    private final String moduleName1 = uuid();
    private final String moduleName2 = uuid();
    private final String configNameKey = "name";
    private AtomicInteger notifyCount;

    @Before
    public void beforeEach() {
        notifyCount = new AtomicInteger(0);
    }

    @Test
    public void testRegisterAndNotify() {
        // Register 3 times, twice with the first module name
        ModuleConfigMonitor.register(moduleName1, this::onConfigChange);
        ModuleConfigMonitor.register(moduleName1, this::onConfigChange);
        ModuleConfigMonitor.register(moduleName2, this::onConfigChange);

        // Notify config change for module 1, should invoke handler twice
        Map<String, Object> config = Map.of(configNameKey, moduleName1);
        ModuleConfigMonitor.notify(moduleName1, config);
        assertThat(notifyCount.get(), is(2));
    }

    private void onConfigChange(Map<String, Object> configMap) {
        assertTrue(configMap.containsKey(configNameKey));
        assertThat(configMap.get(configNameKey), is(moduleName1));
        notifyCount.incrementAndGet();
    }
}
