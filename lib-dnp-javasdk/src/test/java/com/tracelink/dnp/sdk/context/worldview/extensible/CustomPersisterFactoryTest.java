package com.tracelink.dnp.sdk.context.worldview.extensible;

import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.logging.ContextLogger;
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
import io.reactivex.Single;
import org.junit.Test;
import org.mockito.Mockito;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.instanceOf;

/**
 * Unit tests covering runtime custom persister creation from module
 * definitions.
 */
public class CustomPersisterFactoryTest {

    /**
     * Covers the Java custom persister use case where the configured class
     * implements the runtime contract and can be instantiated directly.
     */
    @Test
    public void shouldCreateJavaPersisterForJavaPersister() throws Exception {
        ModuleContext moduleContext = Mockito.mock(ModuleContext.class);
        ClassLoader classLoader = Mockito.mock(ClassLoader.class);
        com.tracelink.dnp.sdk.models.moduledef.CustomPersisterDefinition config =
                new com.tracelink.dnp.sdk.models.moduledef.CustomPersisterDefinition();
        config.setType("LSC_SOM");
        config.setPersister(TestCustomPersister.class.getName());

        Mockito.when(moduleContext.getModuleClassLoader()).thenReturn(classLoader);
        Mockito.doReturn(TestCustomPersister.class)
                .when(classLoader)
                .loadClass(TestCustomPersister.class.getName());

        CustomPersister persister = new CustomPersisterFactory(Mockito.mock(ContextLogger.class))
                .create(config, moduleContext, Mockito.mock(ApplicationCoordinator.class));

        assertThat(persister, instanceOf(TestCustomPersister.class));
    }

    /**
     * Covers the invalid Java custom persister use case where the configured
     * class does not implement the runtime contract.
     */
    @Test(expected = IllegalStateException.class)
    public void shouldFailWhenJavaPersisterDoesNotImplementContract() throws Exception {
        ModuleContext moduleContext = Mockito.mock(ModuleContext.class);
        ClassLoader classLoader = Mockito.mock(ClassLoader.class);
        com.tracelink.dnp.sdk.models.moduledef.CustomPersisterDefinition config =
                new com.tracelink.dnp.sdk.models.moduledef.CustomPersisterDefinition();
        config.setType("LSC_SOM");
        config.setPersister(String.class.getName());

        Mockito.when(moduleContext.getModuleClassLoader()).thenReturn(classLoader);
        Mockito.doReturn(String.class)
                .when(classLoader)
                .loadClass(String.class.getName());

        new CustomPersisterFactory(Mockito.mock(ContextLogger.class))
                .create(config, moduleContext, Mockito.mock(ApplicationCoordinator.class));
    }

    /**
     * Test custom persister implementation used to verify Java factory
     * instantiation.
     */
    public static class TestCustomPersister implements CustomPersister {
        /**
         * Returns a mocked read result for factory test instantiation.
         */
        @Override
        public Single<ReadResult> getObject(DnpContextRx context, String id, ReadContext readContext) {
            return Single.just(Mockito.mock(ReadResult.class));
        }

        /**
         * Returns a mocked write result for factory test instantiation.
         */
        @Override
        public Single<WriteResult> putObject(DnpContextRx context, String payload, WriteContext writeContext) {
            return Single.just(Mockito.mock(WriteResult.class));
        }

        /**
         * Returns a mocked search result for factory test instantiation.
         */
        @Override
        public Single<SearchResult> search(DnpContextRx context,
                                           Query userQuery,
                                           TranslationMetadata translationMetadata,
                                           FilteringCriteria filteringCriteria,
                                           ReadContext readContext) {
            return Single.just(Mockito.mock(SearchResult.class));
        }
    }
}
