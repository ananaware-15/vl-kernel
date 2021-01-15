package com.tracelink.dnp.sdk.context;

import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.util.AbstractMap;
import java.util.Map;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
public class ModuleContextTest {

    @Test
    public void ModuleHealthcheckConfigValidateOptions() {
        long milliSecondFrequency = 30000L;
        int maxFailures = 4;
        long timeout = 30000L;
        Map<String, Object> moduleHealthCheckConfig = Map.ofEntries(
                new AbstractMap.SimpleEntry<>("milliSecondFrequency", milliSecondFrequency),
                new AbstractMap.SimpleEntry<>("maxFailures", maxFailures),
                new AbstractMap.SimpleEntry<>("timeout", timeout)
        );

        Map<String, Object> moduleConfig = Map.ofEntries(
                new AbstractMap.SimpleEntry<>("moduleHealthcheck", moduleHealthCheckConfig)
        );

        ModuleContext moduleContext = ModuleContext.builder()
                .withConfigMap(moduleConfig)
                .build();

        assertNotNull(moduleContext.getModuleHealthcheck());
        assertEquals(milliSecondFrequency, moduleContext.getModuleHealthcheck().getMilliSecondFrequency());
        assertEquals(maxFailures, moduleContext.getModuleHealthcheck().getMaxFailures());
        assertEquals(timeout, moduleContext.getModuleHealthcheck().getTimeout());
    }

    @Test
    public void ModuleHealthcheckConfigNotInConfigmap() {
        // Validates default moduleHealthCheckConfig when
        // module configmap does not contain "moduleHealthcheck" property
        long milliSecondFrequency = 60000L;
        int maxFailures = 3;
        long timeout = 60000L;

        Map<String, Object> moduleConfig = Map.ofEntries();

        ModuleContext moduleContext = ModuleContext.builder()
                .withConfigMap(moduleConfig)
                .build();

        assertNotNull(moduleContext.getModuleHealthcheck());
        assertEquals(milliSecondFrequency, moduleContext.getModuleHealthcheck().getMilliSecondFrequency());
        assertEquals(maxFailures, moduleContext.getModuleHealthcheck().getMaxFailures());
        assertEquals(timeout, moduleContext.getModuleHealthcheck().getTimeout());
    }
}
