package com.tracelink.dnp.sdk.context.worldview.rx;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.worldview.custompersister.CustomPersister;
import com.tracelink.dnp.api.context.worldview.custompersister.context.ReadContext;
import com.tracelink.dnp.api.context.worldview.custompersister.context.WriteContext;
import com.tracelink.dnp.api.context.worldview.custompersister.query.FilteringCriteria;
import com.tracelink.dnp.api.context.worldview.custompersister.query.TranslationMetadata;
import com.tracelink.dnp.api.context.worldview.custompersister.result.ReadResult;
import com.tracelink.dnp.api.context.worldview.custompersister.result.SearchResult;
import com.tracelink.dnp.api.context.worldview.custompersister.result.WriteResult;
import com.tracelink.dnp.api.context.worldview.tldb.query.Query;
import io.reactivex.Single;
import org.junit.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;

public class ExtensibleClientRxImplTest {

    /**
     * Covers the upsert dispatch use case for a registered custom persister
     * type.
     */
    @Test
    public void shouldDispatchUpsertToInvokerByType() {
        DnpContextRx context = mockContext();
        CustomPersister persister = Mockito.mock(CustomPersister.class);
        WriteResult result = Mockito.mock(WriteResult.class);
        WriteContext writeContext = WriteContext.builder().build();
        ContextLogger logger = Mockito.mock(ContextLogger.class);

        Mockito.when(persister.putObject(context, "payload", writeContext)).thenReturn(Single.just(result));

        ExtensibleClientRxImpl client = new ExtensibleClientRxImpl(logger, context, persister, "LSC_SOM");

        client.upsert("payload", writeContext)
                .test()
                .assertValue(result)
                .assertNoErrors();

        Mockito.verify(persister).putObject(context, "payload", writeContext);
    }

    /**
     * Covers the search dispatch use case for a registered custom persister
     * type.
     */
    @Test
    public void shouldDispatchSearchToInvokerByType() {
        DnpContextRx context = mockContext();
        CustomPersister persister = Mockito.mock(CustomPersister.class);
        SearchResult result = Mockito.mock(SearchResult.class);
        ReadContext readContext = ReadContext.builder().build();
        ContextLogger logger = Mockito.mock(ContextLogger.class);
        ArgumentCaptor<TranslationMetadata> translationMetadataCaptor =
                ArgumentCaptor.forClass(TranslationMetadata.class);
        ArgumentCaptor<FilteringCriteria> filteringCriteriaCaptor =
                ArgumentCaptor.forClass(FilteringCriteria.class);

        Mockito.when(persister.search(Mockito.same(context), Mockito.any(Query.class),
                        translationMetadataCaptor.capture(), filteringCriteriaCaptor.capture(), Mockito.same(readContext)))
                .thenReturn(Single.just(result));

        ExtensibleClientRxImpl client = new ExtensibleClientRxImpl(logger, context, persister, "LSC_SOM");
        Query query = Mockito.mock(Query.class);

        client.search(query, readContext)
                .test()
                .assertValue(result)
                .assertNoErrors();

        Mockito.verify(persister).search(Mockito.same(context), Mockito.same(query),
                Mockito.any(TranslationMetadata.class), Mockito.any(FilteringCriteria.class), Mockito.same(readContext));
        assertThat(translationMetadataCaptor.getValue(), is(instanceOf(TranslationMetadata.class)));
        assertThat(filteringCriteriaCaptor.getValue(), is(instanceOf(FilteringCriteria.class)));
        assertThat(translationMetadataCaptor.getValue().values().isEmpty(), is(true));
        assertThat(filteringCriteriaCaptor.getValue().values().isEmpty(), is(true));

        translationMetadataCaptor.getValue().values().put("language", "de");
        filteringCriteriaCaptor.getValue().values().put("status", "ARCHIVED");

        assertThat(translationMetadataCaptor.getValue().values().get("language"), is("de"));
        assertThat(filteringCriteriaCaptor.getValue().values().get("status"), is("ARCHIVED"));
    }

    /**
     * Covers the get dispatch use case for a registered custom persister type.
     */
    @Test
    public void shouldDispatchGetToInvokerByType() {
        DnpContextRx context = mockContext();
        CustomPersister persister = Mockito.mock(CustomPersister.class);
        ReadResult result = Mockito.mock(ReadResult.class);
        ReadContext readContext = ReadContext.builder().build();
        ContextLogger logger = Mockito.mock(ContextLogger.class);

        Mockito.when(persister.getObject(context, "id-1", readContext)).thenReturn(Single.just(result));

        ExtensibleClientRxImpl client = new ExtensibleClientRxImpl(logger, context, persister, "LSC_SOM");

        client.get("id-1", readContext)
                .test()
                .assertValue(result)
                .assertNoErrors();

        Mockito.verify(persister).getObject(context, "id-1", readContext);
    }

    /**
     * Creates a request context with a mocked logger for extensible client
     * tests.
     *
     * @return a mocked reactive DNP context
     */
    private DnpContextRx mockContext() {
        DnpContextRx context = Mockito.mock(DnpContextRx.class);
        ContextLogger logger = Mockito.mock(ContextLogger.class);
        Mockito.when(context.log()).thenReturn(logger);
        return context;
    }
}
