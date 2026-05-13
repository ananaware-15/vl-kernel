package com.tracelink.dnp.sdk.context.worldview.extensible;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.solution.SolutionClient;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.api.context.transport.rx.TransportClientRx;
import com.tracelink.dnp.api.context.worldview.custompersister.CustomPersister;
import com.tracelink.dnp.api.context.worldview.custompersister.context.ReadContext;
import com.tracelink.dnp.api.context.worldview.custompersister.context.WriteContext;
import com.tracelink.dnp.api.context.worldview.custompersister.query.FilteringCriteria;
import com.tracelink.dnp.api.context.worldview.custompersister.query.TranslationMetadata;
import com.tracelink.dnp.api.context.worldview.custompersister.result.ReadResult;
import com.tracelink.dnp.api.context.worldview.custompersister.result.SearchResult;
import com.tracelink.dnp.api.context.worldview.custompersister.result.WriteResult;
import com.tracelink.dnp.api.context.worldview.tldb.query.Query;
import com.tracelink.dnp.polyglot.ApplicationCoordinator;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.worldview.common.DnpHeaderData;
import com.tracelink.dnp.sdk.context.worldview.common.WorldviewMetricRegistry;
import com.tracelink.dnp.sdk.context.worldview.rx.ExtensibleClientRxImpl;
import com.tracelink.dnp.sdk.context.worldview.utils.WvAccessControls;
import com.tracelink.dnp.sdk.models.moduledef.CustomPersisterDefinition;
import com.tracelink.dnp.sdk.models.moduledef.ModuleInformation;
import com.tracelink.dnp.sdk.redis.RedisClient;
import com.tracelink.dnp.sdk.utils.ModuleCollection;
import com.tracelink.wv.utils.common.schema.ClientSchemaManager;
import io.reactivex.Single;
import org.junit.Test;
import org.mockito.Mockito;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.is;

/**
 * Integration-style unit tests covering Java custom persister registry
 * initialization and client dispatch.
 */
public class CustomPersisterRegistryIntegrationTest {

    private static final ReadResult READ_RESULT = Mockito.mock(ReadResult.class);
    private static final WriteResult WRITE_RESULT = Mockito.mock(WriteResult.class);
    private static final SearchResult SEARCH_RESULT = Mockito.mock(SearchResult.class);

    /**
     * Covers the end-to-end Java custom persister flow from module definition
     * initialization through extensible client dispatch.
     */
    @Test
    public void shouldInitializeRegistryAndDispatchJavaPersisterEndToEnd() throws Exception {
        ModuleContext moduleContext = Mockito.mock(ModuleContext.class);
        ClassLoader classLoader = Mockito.mock(ClassLoader.class);
        DnpContextRx context = Mockito.mock(DnpContextRx.class);
        ContextLogger logger = Mockito.mock(ContextLogger.class);
        DnpHeaderData dnpHeaderData = Mockito.mock(DnpHeaderData.class);
        ClientSchemaManager clientSchemaManager = Mockito.mock(ClientSchemaManager.class);
        WvAccessControls wvAccessControls = Mockito.mock(WvAccessControls.class);
        WorldviewMetricRegistry worldviewMetricRegistry = Mockito.mock(WorldviewMetricRegistry.class);
        RedisClient redisClient = Mockito.mock(RedisClient.class);
        SolutionClient solutionClient = Mockito.mock(SolutionClient.class);
        TransportClientRx transportClientRx = Mockito.mock(TransportClientRx.class);
        EventClientRx eventClientRx = Mockito.mock(EventClientRx.class);
        ModuleInformation moduleInformation = new ModuleInformation();
        CustomPersisterDefinition customPersisterDefinition = new CustomPersisterDefinition();
        customPersisterDefinition.setType("LSC_SOM");
        customPersisterDefinition.setPersister(TestCustomPersister.class.getName());
        moduleInformation.setCustomPersisters(java.util.List.of(customPersisterDefinition));

        Mockito.when(moduleContext.getModuleClassLoader()).thenReturn(classLoader);
        Mockito.when(moduleContext.moduleHash()).thenReturn(54321);
        Mockito.doReturn(TestCustomPersister.class)
                .when(classLoader)
                .loadClass(TestCustomPersister.class.getName());
        Mockito.when(context.log()).thenReturn(logger);
        Mockito.when(context.solution()).thenReturn(solutionClient);
        Mockito.when(solutionClient.id()).thenReturn("solution-1");
        Mockito.when(context.transport()).thenReturn(transportClientRx);
        Mockito.when(transportClientRx.events()).thenReturn(eventClientRx);
        Mockito.when(dnpHeaderData.getOwnerId()).thenReturn("owner-1");
        Mockito.when(dnpHeaderData.getContextualOwner()).thenReturn("owner-1");
        Mockito.when(dnpHeaderData.getAppName()).thenReturn("");
        Mockito.when(dnpHeaderData.getDataSpace()).thenReturn("");
        Mockito.when(dnpHeaderData.getProcessNetworkId()).thenReturn("");

        String payload = "{\"id\":\"extensible-doc-1\",\"name\":\"extensible test document\"}";

        try {
            CustomPersisterRegistry registry = new CustomPersisterRegistryInitializer(logger)
                    .initialize(moduleContext, moduleInformation, Mockito.mock(ApplicationCoordinator.class));

            ExtensibleClientRxImpl client = new ExtensibleClientRxImpl(logger, context,
                    registry.getRequired("LSC_SOM"), "LSC_SOM", dnpHeaderData, clientSchemaManager,
                    wvAccessControls, worldviewMetricRegistry, redisClient, solutionClient);

            assertThat(client.get("id-1", ReadContext.builder().build()).blockingGet(), is(READ_RESULT));
            assertThat(client.upsert(payload, WriteContext.builder().build()).blockingGet(), is(WRITE_RESULT));
            Query query = Mockito.mock(Query.class);
            assertThat(client.search(query, ReadContext.builder().build()).blockingGet(), is(SEARCH_RESULT));
        } finally {
            ModuleCollection.removeAll(moduleContext);
        }
    }

    /**
     * Test custom persister implementation used to verify registry dispatch.
     */
    public static class TestCustomPersister implements CustomPersister {
        /**
         * Returns the fixed read result used by the integration test.
         */
        @Override
        public Single<ReadResult> getObject(DnpContextRx context, String id, ReadContext readContext) {
            return Single.just(READ_RESULT);
        }

        /**
         * Returns the fixed write result used by the integration test.
         */
        @Override
        public Single<WriteResult> putObject(DnpContextRx context, String payload, WriteContext writeContext) {
            return Single.just(WRITE_RESULT);
        }

        /**
         * Returns the fixed search result used by the integration test.
         */
        @Override
        public Single<SearchResult> search(DnpContextRx context,
                                           Query userQuery,
                                           TranslationMetadata translationMetadata,
                                           FilteringCriteria filteringCriteria,
                                           ReadContext readContext) {
            return Single.just(SEARCH_RESULT);
        }
    }
}
