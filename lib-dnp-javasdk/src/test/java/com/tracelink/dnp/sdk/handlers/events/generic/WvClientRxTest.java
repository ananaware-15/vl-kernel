package com.tracelink.dnp.sdk.handlers.events.generic;

import com.google.common.collect.Lists;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.worldview.rx.TLDBClientRx;
import com.tracelink.dnp.api.context.worldview.rx.WorldviewClientRx;
import com.tracelink.dnp.api.context.worldview.tldb.context.ReadContext;
import com.tracelink.dnp.api.context.worldview.tldb.context.WriteContext;
import com.tracelink.dnp.api.context.worldview.tldb.query.Clause;
import com.tracelink.dnp.api.context.worldview.tldb.query.Filters;
import com.tracelink.dnp.api.context.worldview.tldb.query.Query;
import com.tracelink.dnp.api.context.worldview.tldb.result.DeleteResult;
import com.tracelink.dnp.api.context.worldview.tldb.result.ReadResult;
import com.tracelink.dnp.api.context.worldview.tldb.result.ReadResultEntry;
import com.tracelink.dnp.api.context.worldview.tldb.result.WriteResult;
import com.tracelink.dnp.api.context.worldview.tldb.result.WriteResultEntry;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import com.tracelink.dnp.sdk.utils.EventUtils;
import com.tracelink.dnp.testutils.UnitTestUtils;
import com.tracelink.dnp.utils.parser.Json;
import io.reactivex.Single;
import org.junit.Before;
import org.junit.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.Mockito;

import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Optional;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.containsString;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyString;
import static org.powermock.api.mockito.PowerMockito.mock;
import static org.powermock.api.mockito.PowerMockito.spy;
import static org.powermock.api.mockito.PowerMockito.when;

public class WvClientRxTest {
    @Mock
    private DnpContextRx context;

    @Mock
    private ContextLogger contextLogger;

    private GenericTLObject entryObject;

    @Mock
    private TLDBClientRx tldbClientRx;

    private WvClientRx wvClientRx;

    @Before
    public void beforeEach() {
        context = mock(DnpContextRx.class);

        contextLogger = spy(UnitTestUtils.createUnitTestLogger(getClass()));
        when(context.log()).thenReturn(contextLogger);

        WorldviewClientRx worldviewClientRx = mock(WorldviewClientRx.class);
        when(context.worldview()).thenReturn(worldviewClientRx);

        tldbClientRx = mock(TLDBClientRx.class);
        when(worldviewClientRx.tldb()).thenReturn(tldbClientRx);
    }

    @Test
    public void testRead() {
        wvClientRx = new WvClientRx(context, EventUtils.DataObjectEventType.READ);
        ReadResult readResult = mock(ReadResult.class);
        ReadResultEntry readResultEntry = mock(ReadResultEntry.class);
        entryObject = new GenericTLObject()
                .with("numberType", 1)
                .with("stringType", "test");
        String entryJson = Json.encode(entryObject).get();
        when(readResultEntry.payload()).thenReturn(Optional.of(entryJson));
        when(readResult.documents()).thenReturn(List.of(readResultEntry));
        when(tldbClientRx.getOne(anyString(), any(ReadContext.class)))
                .thenReturn(Single.just(readResult));

        wvClientRx.read("testId", "testSchemaId")
                .test()
                .assertNoErrors();
    }

    @Test
    public void testGetMany() {
        wvClientRx = new WvClientRx(context, EventUtils.DataObjectEventType.READ);

        ReadResult readResult = mock(ReadResult.class);

        ReadResultEntry readResultEntry = mock(ReadResultEntry.class);

        entryObject = new GenericTLObject()
                .with("numberType", 1)
                .with("stringType", "test");
        String entryJson = Json.encode(entryObject).get();
        when(readResultEntry.payload()).thenReturn(Optional.of(entryJson));

        when(readResult.documents()).thenReturn(List.of(readResultEntry));


        when(tldbClientRx.getMany(anyList(), any(ReadContext.class)))
                .thenReturn(Single.just(readResult));

        wvClientRx.getMany(List.of("testId"), "testSchemaId")
                .test()
                .assertNoErrors();
    }

    @Test
    public void testQuery() {
        wvClientRx = new WvClientRx(context, EventUtils.DataObjectEventType.QUERY);
        String schemaId = "my-app:query-foo";
        List<Clause> terms = Lists.newArrayList(
                Filters.equal(schemaId, "index-foo", "foo"),
                Filters.equal(schemaId, "index-bar", "bar"));
        Query query = Filters.query(Filters.and(terms));

        entryObject = Json.convertValue(query, GenericTLObject.class).orElse(new GenericTLObject());

        ReadResult readResult = mock(ReadResult.class);
        ReadResultEntry readResultEntry = mock(ReadResultEntry.class);
        String entryJson = Json.encode(entryObject).get();
        when(readResultEntry.payload()).thenReturn(Optional.of(entryJson));
        when(readResult.documents()).thenReturn(List.of(readResultEntry));
        when(tldbClientRx.query(any(), any(ReadContext.class)))
                .thenReturn(Single.just(readResult));

        wvClientRx.query(entryObject, schemaId + ":v1")
                .test()
                .assertNoErrors();
    }

    @Test
    public void testQueryOldFormat() {
        wvClientRx = new WvClientRx(context, EventUtils.DataObjectEventType.QUERY);
        String schemaId = "my-app:query-foo:v1";
        List<Clause> terms = Lists.newArrayList(
                Filters.equal(schemaId + ".json", "index-foo", "foo"),
                Filters.equal(schemaId + ".json", "index-bar", "bar"));
        Query query = Filters.query(Filters.and(terms));

        entryObject = Json.convertValue(query, GenericTLObject.class).orElse(new GenericTLObject());

        ReadResult readResult = mock(ReadResult.class);
        ReadResultEntry readResultEntry = mock(ReadResultEntry.class);
        String entryJson = Json.encode(entryObject).get();
        when(readResultEntry.payload()).thenReturn(Optional.of(entryJson));
        when(readResult.documents()).thenReturn(List.of(readResultEntry));
        when(tldbClientRx.query(any(), any(ReadContext.class)))
                .thenReturn(Single.just(readResult));

        wvClientRx.query(entryObject, schemaId)
                .test()
                .assertNoErrors();
    }

    @Test
    public void testQuerySchemaCheckFail() {
        wvClientRx = new WvClientRx(context, EventUtils.DataObjectEventType.QUERY);
        String schemaId = "my-app:query-foo";
        List<Clause> terms = Lists.newArrayList(
                Filters.equal(schemaId, "index-foo", "foo"),
                Filters.equal(schemaId, "index-bar", "bar"));
        Query query = Filters.query(Filters.and(terms));

        entryObject = Json.convertValue(query, GenericTLObject.class).orElse(new GenericTLObject());

        ReadResult readResult = mock(ReadResult.class);
        ReadResultEntry readResultEntry = mock(ReadResultEntry.class);
        String entryJson = Json.encode(entryObject).get();
        when(readResultEntry.payload()).thenReturn(Optional.of(entryJson));
        when(readResult.documents()).thenReturn(List.of(readResultEntry));
        when(tldbClientRx.query(any(), any(ReadContext.class)))
                .thenReturn(Single.just(readResult));

        String expectedErrorMsg = "schemaId and the event do not match";
        wvClientRx.query(entryObject, "my-app:query-bar:v1")
                .test()
                .assertError(BadRequestException.class)
                .assertError(ex -> ex.getMessage().contains(expectedErrorMsg));

        ArgumentCaptor<String> logMsgCaptor = ArgumentCaptor.forClass(String.class);
        ArgumentCaptor<Throwable> logErrCaptor = ArgumentCaptor.forClass(Throwable.class);
        Mockito.verify(contextLogger).error(logMsgCaptor.capture(), logErrCaptor.capture());
        assertThat(logMsgCaptor.getValue(), containsString(expectedErrorMsg));
        assertThat(logErrCaptor.getValue().getMessage(), containsString(expectedErrorMsg));
    }

    @SuppressWarnings("unchecked")
    @Test
    public void testQueryBadEvent() {
        wvClientRx = new WvClientRx(context, EventUtils.DataObjectEventType.QUERY);
        String schemaId = "my-app:query-foo";
        List<Clause> terms = Lists.newArrayList(
                Filters.equal(schemaId, "index-foo", "foo"),
                Filters.equal(schemaId, "index-bar", "bar"));
        Query query = Filters.query(Filters.and(terms));

        entryObject = Json.convertValue(query, GenericTLObject.class).orElse(new GenericTLObject());

        // Remove the "type" from the first predicate
        List<Map<String, Object>> predicates = (List<Map<String, Object>>) entryObject.get("predicates");
        Map<String, Object> predicate = predicates.get(0);
        predicate.remove("type");

        ReadResult readResult = mock(ReadResult.class);
        ReadResultEntry readResultEntry = mock(ReadResultEntry.class);
        String entryJson = Json.encode(entryObject).get();
        when(readResultEntry.payload()).thenReturn(Optional.of(entryJson));
        when(readResult.documents()).thenReturn(List.of(readResultEntry));
        when(tldbClientRx.query(any(), any(ReadContext.class)))
                .thenReturn(Single.just(readResult));

        wvClientRx.query(entryObject, schemaId + ":v1")
                .test()
                .assertError(BadRequestException.class)
                .assertError(ex -> ex.getMessage().contains("Failed to encode class"));
    }

    @Test
    public void testQueryAll() {
        wvClientRx = new WvClientRx(context, EventUtils.DataObjectEventType.QUERY);
        ReadResult readResult = mock(ReadResult.class);
        ReadResultEntry readResultEntry = mock(ReadResultEntry.class);
        entryObject = new GenericTLObject()
                .with("numberType", 1)
                .with("stringType", "test");
        String entryJson = Json.encode(entryObject).get();
        when(readResultEntry.payload()).thenReturn(Optional.of(entryJson));
        when(readResult.documents()).thenReturn(List.of(readResultEntry));
        when(tldbClientRx.query(any(), any(ReadContext.class)))
                .thenReturn(Single.just(readResult));

        wvClientRx.queryAll("testId", "testSchemaId")
                .test()
                .assertNoErrors();
    }

    @Test
    public void testUpdate() {
        wvClientRx = new WvClientRx(context, EventUtils.DataObjectEventType.UPDATE);
        WriteResult writeResult = mock(WriteResult.class);
        WriteResultEntry writeResultEntry = mock(WriteResultEntry.class);
        entryObject = new GenericTLObject()
                .with("primaryKey", "test:test")
                .with("stringType", "test");
        String entryJson = Json.encode(entryObject).get();
        when(writeResultEntry.payload())
                .thenReturn(entryJson);
        when(writeResult.documents()).thenReturn(List.of(writeResultEntry));
        when(writeResultEntry.primaryKey()).thenReturn("test#test");
        when(tldbClientRx.saveOne(any(), any(WriteContext.class)))
                .thenReturn(Single.just(writeResult));

        wvClientRx.update("test", entryJson)
                .test()
                .assertNoErrors();

    }

    @Test
    public void testCreate() {
        wvClientRx = new WvClientRx(context, EventUtils.DataObjectEventType.CREATE);
        WriteResult writeResult = mock(WriteResult.class);
        WriteResultEntry writeResultEntry = mock(WriteResultEntry.class);
        entryObject = new GenericTLObject()
                .with("primaryKey", "test:test")
                .with("stringType", "test");
        String entryJson = Json.encode(entryObject).get();
        when(writeResultEntry.payload())
                .thenReturn(entryJson);
        when(writeResult.documents()).thenReturn(List.of(writeResultEntry));
        when(writeResultEntry.primaryKey()).thenReturn("test#test");
        when(tldbClientRx.insertOne(any(), any(WriteContext.class)))
                .thenReturn(Single.just(writeResult));

        wvClientRx.create("test", entryJson)
                .test()
                .assertNoErrors();
    }

    @Test
    public void testDelete() {
        wvClientRx = new WvClientRx(context, EventUtils.DataObjectEventType.DELETE);
        DeleteResult deleteResult = mock(DeleteResult.class);
        when(tldbClientRx.deleteOne(any(), any(WriteContext.class)))
                .thenReturn(Single.just(deleteResult));
        wvClientRx.delete("test", "test")
                .test()
                .assertNoErrors();
    }

    @Test
    public void testReadWithExceptions() {
        wvClientRx = new WvClientRx(context, EventUtils.DataObjectEventType.READ);
        ReadResult readResult = mock(ReadResult.class);
        ReadResultEntry readResultEntry = mock(ReadResultEntry.class);
        entryObject = new GenericTLObject()
                .with("numberType", 1)
                .with("stringType", "test");
        String entryJson = Json.encode(entryObject).get();
        when(readResultEntry.payload()).thenReturn(Optional.of(entryJson));
        when(readResult.documents()).thenReturn(List.of(readResultEntry));
        when(tldbClientRx.getOne(anyString(), any(ReadContext.class)))
                .thenReturn(Single.error(new BadRequestException("doesnt matter")));

        wvClientRx.read("testId", "testSchemaId")
                .test()
                .assertError(BadRequestException.class);

        when(tldbClientRx.getOne(anyString(), any(ReadContext.class)))
                .thenReturn(Single.error(new NoSuchElementException("doesnt matter")));

        wvClientRx.read("testId", "testSchemaId")
                .test()
                .assertError(BadRequestException.class);
    }
}