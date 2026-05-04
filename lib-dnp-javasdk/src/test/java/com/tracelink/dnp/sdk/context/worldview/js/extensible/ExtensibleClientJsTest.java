package com.tracelink.dnp.sdk.context.worldview.js.extensible;

import com.tracelink.dnp.api.context.worldview.custompersister.context.ReadContext;
import com.tracelink.dnp.api.context.worldview.custompersister.context.WriteContext;
import com.tracelink.dnp.api.context.worldview.custompersister.result.DeleteResult;
import com.tracelink.dnp.api.context.worldview.custompersister.result.ReadResult;
import com.tracelink.dnp.api.context.worldview.custompersister.result.SearchResult;
import com.tracelink.dnp.api.context.worldview.custompersister.result.WriteResult;
import com.tracelink.dnp.api.context.worldview.rx.ExtensibleClientRx;
import com.tracelink.dnp.api.context.worldview.tldb.query.Query;
import com.tracelink.dnp.api.models.TLJsonObject;
import com.tracelink.dnp.polyglot.PolyglotInterop;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Maybe;
import io.reactivex.Single;
import org.graalvm.polyglot.Value;
import org.junit.Before;
import org.junit.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.same;

public class ExtensibleClientJsTest {

    private ExtensibleClientRx extensibleClientRx;
    private PolyglotInterop polyglotInterop;
    private ExtensibleClientJs extensibleClientJs;

    @Before
    public void setUp() {
        extensibleClientRx = Mockito.mock(ExtensibleClientRx.class);
        polyglotInterop = Mockito.mock(PolyglotInterop.class);
        extensibleClientJs = new ExtensibleClientJs(extensibleClientRx, polyglotInterop);
    }

    @Test
    public void testUpsertUsesProvidedWriteOptions() {
        WriteContext writeContext = WriteContext.builder().build();
        WriteResult writeResult = Mockito.mock(WriteResult.class);
        Value expected = Value.asValue("upsert-promise");

        Mockito.when(extensibleClientRx.upsert(eq("payload"), same(writeContext)))
                .thenReturn(Single.just(writeResult));
        Mockito.when(polyglotInterop.toAsyncObject(any())).thenReturn(expected);

        Value actual = extensibleClientJs.upsert("payload", writeContext);

        assertThat(actual, is(expected));
        Mockito.verify(extensibleClientRx).upsert("payload", writeContext);
    }

    @Test
    public void testUpsertBuildsDefaultWriteOptionsWhenNull() {
        WriteResult writeResult = Mockito.mock(WriteResult.class);
        Value expected = Value.asValue("upsert-promise");
        ArgumentCaptor<WriteContext> captor = ArgumentCaptor.forClass(WriteContext.class);

        Mockito.when(extensibleClientRx.upsert(eq("payload"), captor.capture()))
                .thenReturn(Single.just(writeResult));
        Mockito.when(polyglotInterop.toAsyncObject(any())).thenReturn(expected);

        Value actual = extensibleClientJs.upsert("payload", null);

        assertThat(actual, is(expected));
        assertThat(captor.getValue(), notNullValue());
    }

    @Test
    public void testDeleteUsesProvidedWriteContext() {
        WriteContext writeContext = WriteContext.builder().build();
        DeleteResult deleteResult = Mockito.mock(DeleteResult.class);
        Value expected = Value.asValue("delete-promise");

        Mockito.when(extensibleClientRx.delete(eq("doc-id"), same(writeContext)))
                .thenReturn(Single.just(deleteResult));
        Mockito.when(polyglotInterop.toAsyncObject(any())).thenReturn(expected);

        Value actual = extensibleClientJs.delete("doc-id", writeContext);

        assertThat(actual, is(expected));
        Mockito.verify(extensibleClientRx).delete("doc-id", writeContext);
    }

    @Test
    public void testDeleteBuildsDefaultWriteContextWhenNull() {
        DeleteResult deleteResult = Mockito.mock(DeleteResult.class);
        Value expected = Value.asValue("delete-promise");
        ArgumentCaptor<WriteContext> captor = ArgumentCaptor.forClass(WriteContext.class);

        Mockito.when(extensibleClientRx.delete(eq("doc-id"), captor.capture()))
                .thenReturn(Single.just(deleteResult));
        Mockito.when(polyglotInterop.toAsyncObject(any())).thenReturn(expected);

        Value actual = extensibleClientJs.delete("doc-id", null);

        assertThat(actual, is(expected));
        assertThat(captor.getValue(), notNullValue());
    }

    @Test
    public void testSearchUsesProvidedReadContext() {
        TLJsonObject queryJson = Mockito.mock(TLJsonObject.class);
        Query query = new Query();
        ReadContext readContext = ReadContext.builder().build();
        SearchResult searchResult = Mockito.mock(SearchResult.class);
        Value expected = Value.asValue("search-promise");
        @SuppressWarnings("unchecked")
        ArgumentCaptor<Single<SearchResult>> singleCaptor = ArgumentCaptor.forClass(Single.class);

        Mockito.when(queryJson.mapTo(Query.class)).thenReturn(Try.of(() -> query));
        Mockito.when(extensibleClientRx.search(same(query), same(readContext)))
                .thenReturn(Single.just(searchResult));
        Mockito.when(polyglotInterop.toAsyncObject(any())).thenReturn(expected);

        Value actual = extensibleClientJs.search(queryJson, readContext);

        assertThat(actual, is(expected));
        Mockito.verify(polyglotInterop).toAsyncObject(singleCaptor.capture());
        singleCaptor.getValue().test().assertNoErrors();
        Mockito.verify(extensibleClientRx).search(query, readContext);
    }

    @Test
    public void testSearchBuildsDefaultReadContextWhenNull() {
        TLJsonObject query = Mockito.mock(TLJsonObject.class);
        Query mappedQuery = new Query();
        SearchResult searchResult = Mockito.mock(SearchResult.class);
        Value expected = Value.asValue("search-promise");
        ArgumentCaptor<ReadContext> captor = ArgumentCaptor.forClass(ReadContext.class);
        @SuppressWarnings("unchecked")
        ArgumentCaptor<Single<SearchResult>> singleCaptor = ArgumentCaptor.forClass(Single.class);

        Mockito.when(query.mapTo(Query.class)).thenReturn(Try.of(() -> mappedQuery));
        Mockito.when(extensibleClientRx.search(same(mappedQuery), any(ReadContext.class)))
                .thenReturn(Single.just(searchResult));
        Mockito.when(polyglotInterop.toAsyncObject(any())).thenReturn(expected);

        Value actual = extensibleClientJs.search(query, null);

        assertThat(actual, is(expected));
        Mockito.verify(polyglotInterop).toAsyncObject(singleCaptor.capture());
        singleCaptor.getValue().test().assertNoErrors();
        Mockito.verify(extensibleClientRx).search(same(mappedQuery), captor.capture());
        assertThat(captor.getValue(), notNullValue());
    }

    @Test
    public void testGetUsesProvidedReadContext() {
        ReadContext readContext = ReadContext.builder().build();
        ReadResult readResult = Mockito.mock(ReadResult.class);
        Value expected = Value.asValue("get-promise");

        Mockito.when(extensibleClientRx.get(eq("doc-id"), same(readContext)))
                .thenReturn(Maybe.just(readResult));
        Mockito.when(polyglotInterop.toAsyncObject(any())).thenReturn(expected);

        Value actual = extensibleClientJs.get("doc-id", readContext);

        assertThat(actual, is(expected));
        Mockito.verify(extensibleClientRx).get("doc-id", readContext);
    }

    @Test
    public void testGetBuildsDefaultReadContextWhenNull() {
        ReadResult readResult = Mockito.mock(ReadResult.class);
        Value expected = Value.asValue("get-promise");
        ArgumentCaptor<ReadContext> captor = ArgumentCaptor.forClass(ReadContext.class);

        Mockito.when(extensibleClientRx.get(eq("doc-id"), captor.capture()))
                .thenReturn(Maybe.just(readResult));
        Mockito.when(polyglotInterop.toAsyncObject(any())).thenReturn(expected);

        Value actual = extensibleClientJs.get("doc-id", null);

        assertThat(actual, is(expected));
        assertThat(captor.getValue(), notNullValue());
    }
}
