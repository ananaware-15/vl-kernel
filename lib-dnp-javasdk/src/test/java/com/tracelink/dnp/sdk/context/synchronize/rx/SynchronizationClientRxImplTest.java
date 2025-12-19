package com.tracelink.dnp.sdk.context.synchronize.rx;

import com.google.common.collect.Lists;
import com.tracelink.dnp.api.context.synchronize.LeaderElectClient;
import com.tracelink.dnp.api.context.synchronize.Uniqueness;
import com.tracelink.dnp.api.context.synchronize.rx.LockClientRx;
import com.tracelink.dnp.api.context.synchronize.rx.SynchronizationClientRx;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.synchronize.LeaderElectCollection;
import com.tracelink.dnp.sdk.context.synchronize.LeaderElectTestClient;
import com.tracelink.dnp.sdk.context.synchronize.LockTestClient;
import com.tracelink.dnp.sdk.metrics.MetricRegistry;
import com.tracelink.dnp.sdk.utils.ModuleCollection;
import com.tracelink.dnp.sdk.utils.TestUtils;
import io.micrometer.core.instrument.Measurement;
import io.micrometer.core.instrument.Meter;
import io.vertx.micrometer.backends.BackendRegistries;
import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import java.util.EnumSet;
import java.util.List;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;

public class SynchronizationClientRxImplTest {

    private static final String APP_NAME = "APP";
    private static final String MODULE_NAME = "MODULE";
    private static final String VERSION = "VERSION";
    private static final String MANIFEST = "MANIFEST";

    private LeaderElectCollection collection;
    private ModuleContext moduleContext;
    private SynchronizationClientRx synchronizationClient;

    @BeforeClass
    public static void beforeAll() {
        TestUtils.setupMicrometerMetrics();
    }

    @Before
    public void beforeEach() {
        collection = new LeaderElectCollection();
        moduleContext = genModuleContext();
        MetricRegistry metricRegistry = new MetricRegistry(moduleContext);
        ModuleCollection.addItems(moduleContext, collection, metricRegistry);

        synchronizationClient = new SynchronizationClientRxImpl(moduleContext);
    }

    @After
    public void afterEach() {
        ModuleCollection.removeAll(moduleContext);
        BackendRegistries.getDefaultNow().clear();
    }

    @Test
    public void testLeaderDefault() {
        String name = "testLeader";
        LeaderElectClient client = synchronizationClient.leader(name);
        assertThat(client, is(notNullValue()));
        assertThat(collection.clients().size(), is(1));

        LeaderElectTestClient testClient = (LeaderElectTestClient) client;
        assertThat(testClient.getName(), is(String.join(".", APP_NAME, MANIFEST, MODULE_NAME, VERSION, name)));
    }

    @Test
    public void testLeaderUniqueness() {
        String name = "testLeaderUniqueness";
        LeaderElectClient client = synchronizationClient
                .leader(name, EnumSet.of(Uniqueness.MODULE, Uniqueness.MANIFEST));
        assertThat(client, is(notNullValue()));
        assertThat(collection.clients().size(), is(1));

        LeaderElectTestClient testClient = (LeaderElectTestClient) client;
        assertThat(testClient.getName(), is(String.join(".", APP_NAME, MANIFEST, MODULE_NAME, name)));
    }

    @Test
    public void testLeaderMetrics() {
        // Create leader elect client
        String name = "testLeaderMetrics";
        LeaderElectClient client = synchronizationClient.leader(name);
        assertThat(client, is(notNullValue()));

        // Get metrics list
        List<Meter> meters = BackendRegistries.getDefaultNow().getMeters();
        assertThat(meters.size(), is(1));

        Meter meter = meters.get(0);
        assertThat(meter.getId().getName(), is(String.join(".",
                APP_NAME, MODULE_NAME, "leader", MANIFEST, MODULE_NAME, VERSION, name, "state")));

        // Measure the metric; not currently the leader so value should be 0
        List<Measurement> measurements = Lists.newArrayList(meter.measure().iterator());
        assertThat(measurements.size(), is(1));
        assertThat(measurements.get(0).getValue(), is(0.0));

        // Become the leader
        LeaderElectTestClient testClient = (LeaderElectTestClient) client;
        testClient.setLeader(true);

        // Measure again, metric value should now be 1
        measurements = Lists.newArrayList(meter.measure().iterator());
        assertThat(measurements.size(), is(1));
        assertThat(measurements.get(0).getValue(), is(1.0));
    }

    @Test
    public void testLockDefault() {
        String name = "testLockDefault";
        LockClientRx client = synchronizationClient.lock(name);
        assertThat(client, is(notNullValue()));

        LockTestClient testClient = (LockTestClient) client;
        assertThat(testClient.getName(), is(String.join(".", APP_NAME, MANIFEST, MODULE_NAME, VERSION, name)));
    }

    @Test
    public void testLockUniqueness() {
        String name = "testLockUniqueness";
        LockClientRx client = synchronizationClient
                .lock(name, EnumSet.of(Uniqueness.MODULE, Uniqueness.MANIFEST));
        assertThat(client, is(notNullValue()));

        LockTestClient testClient = (LockTestClient) client;
        assertThat(testClient.getName(), is(String.join(".", APP_NAME, MANIFEST, MODULE_NAME, name)));
    }

    private ModuleContext genModuleContext() {
        return ModuleContext.builder()
                .withAppName(APP_NAME)
                .withModuleName(MODULE_NAME)
                .withBuildName(VERSION)
                .withManifestId(MANIFEST)
                .build();
    }
}
