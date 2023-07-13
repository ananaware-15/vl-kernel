package com.tracelink.dnp.sdk.context.synchronize;

import com.tracelink.dnp.api.context.synchronize.LeaderElectClient;
import com.tracelink.dnp.api.context.synchronize.SynchronizationClient;
import com.tracelink.dnp.api.context.synchronize.SynchronizationClient.LeaderUniqueness;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.utils.ModuleCollection;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.util.EnumSet;

import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;
import static org.junit.Assert.assertThat;

public class SynchronizationClientImplTest {

    private static final String APP_NAME = "APP";
    private static final String MODULE_NAME = "MODULE";
    private static final String VERSION = "VERSION";
    private static final String MANIFEST = "MANIFEST";

    private LeaderElectCollection collection;
    private ModuleContext moduleContext;
    private SynchronizationClient synchronizationClient;

    @Before
    public void beforeEach() {
        collection = new LeaderElectCollection();
        moduleContext = genModuleContext();
        ModuleCollection.addItems(moduleContext, collection);

        synchronizationClient = new SynchronizationClientImpl(moduleContext);
    }

    @After
    public void afterEach() {
        ModuleCollection.removeAll(moduleContext);
    }

    @Test
    public void testLeaderDefault() {
        String name = "testLeader";
        LeaderElectClient client = synchronizationClient.leader(name);
        assertThat(client, is(notNullValue()));
        assertThat(collection.clients().size(), is(1));

        LeaderElectTestClient testClient = (LeaderElectTestClient) client;
        assertThat(testClient.getName(), is(String.join(".", APP_NAME, MODULE_NAME, VERSION, MANIFEST, name)));
    }

    @Test
    public void testLeaderUniqueness() {
        String name = "testLeaderUniqueness";
        LeaderElectClient client = synchronizationClient
                .leader(name, EnumSet.of(LeaderUniqueness.MODULE, LeaderUniqueness.MANIFEST));
        assertThat(client, is(notNullValue()));
        assertThat(collection.clients().size(), is(1));

        LeaderElectTestClient testClient = (LeaderElectTestClient) client;
        assertThat(testClient.getName(), is(String.join(".", APP_NAME, MODULE_NAME, MANIFEST, name)));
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
