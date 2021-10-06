package com.tracelink.dnp.sdk.config;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.context.ModuleContext;
import io.reactivex.Completable;
import org.junit.Before;
import org.junit.Test;
import org.mockito.Mockito;

import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.hamcrest.Matchers.is;
import static org.junit.Assert.assertThat;
import static org.junit.Assert.assertTrue;

public class ModuleConfigMonitorTest {

    private static final String configNameKey = "name";
    private final String moduleName1 = uuid();
    private final ModuleContext moduleContext1 = generateModuleContext(moduleName1);
    private final ModuleContext moduleContext2 = generateModuleContext(uuid());
    private AtomicInteger notifyCount;

    @Before
    public void beforeEach() {
        notifyCount = new AtomicInteger(0);
    }

    @Test
    public void testRegisterAndNotify() {
        // Register 3 times, twice with the first module name
        ModuleConfigMonitor.register(moduleContext1, this::onConfigChange);
        ModuleConfigMonitor.register(moduleContext1, this::onConfigChange);
        ModuleConfigMonitor.register(moduleContext2, this::onConfigChange);

        // Notify config change for module 1, should invoke handler twice
        Map<String, Object> config = Map.of(configNameKey, moduleName1);
        ModuleConfigMonitor.notify(moduleContext1, config, Mockito.mock(ContextLogger.class))
                .test()
                .assertNoErrors();

        assertThat(notifyCount.get(), is(2));
    }

    private Completable onConfigChange(Map<String, Object> configMap) {
        return Completable.fromAction(() -> {
            assertTrue(configMap.containsKey(configNameKey));
            assertThat(configMap.get(configNameKey), is(moduleName1));
            notifyCount.incrementAndGet();
        });
    }

    private ModuleContext generateModuleContext(String name) {
        return ModuleContext.builder()
                .withModuleName(name)
                .withManifestId(uuid())
                .withBuildName("develop-1.0.0-2_plattest03")
                .withJar("build/output/module-test-app-develop-1.0.0-2_plattest03.jar")
                .withModuleType("java")
                .build();
    }
}
