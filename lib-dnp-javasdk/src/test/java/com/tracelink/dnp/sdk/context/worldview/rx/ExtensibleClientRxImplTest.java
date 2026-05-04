package com.tracelink.dnp.sdk.context.worldview.rx;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.worldview.custompersister.context.ReadContext;
import com.tracelink.dnp.api.context.worldview.custompersister.context.WriteContext;
import com.tracelink.dnp.api.context.worldview.custompersister.result.DeleteResult;
import com.tracelink.dnp.api.context.worldview.custompersister.result.ReadResult;
import com.tracelink.dnp.api.context.worldview.custompersister.result.SearchResult;
import com.tracelink.dnp.api.context.worldview.custompersister.result.WriteResult;
import com.tracelink.dnp.api.context.worldview.rx.ExtensibleClientRx;
import com.tracelink.dnp.api.context.worldview.rx.WorldviewClientRx;
import com.tracelink.dnp.api.context.worldview.tldb.query.Query;
import org.junit.Before;
import org.junit.Test;
import org.mockito.Mockito;
import org.powermock.reflect.Whitebox;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.junit.Assert.assertNotNull;

public class ExtensibleClientRxImplTest {

    private static final String EXPECTED_TYPE = "default-type";

    private ExtensibleClientRx client;
    private ExtensibleClientRx extensibleClient;
    private WorldviewClientRx worldviewClientRx;
    private WriteContext writeContext;
    private ReadContext readContext;
    private ContextLogger contextLogger;
    private DnpContextRx dnpContextRx;

    @Before
    public void setUp() {
        dnpContextRx = Mockito.mock(DnpContextRx.class);
        worldviewClientRx = Mockito.mock(WorldviewClientRx.class);
        contextLogger = Mockito.mock(ContextLogger.class);
        Mockito.when(dnpContextRx.log()).thenReturn(contextLogger);
        Mockito.when(dnpContextRx.worldview()).thenReturn(worldviewClientRx);
        extensibleClient = new ExtensibleClientRxBuilder()
                .withDnpContextRx(dnpContextRx)
                .build();
        Mockito.when(worldviewClientRx.extensible(Mockito.anyString())).thenAnswer(invocation -> {
            String requestedType = invocation.getArgument(0);
            ((ExtensibleClientRxImpl) extensibleClient).setType(requestedType);
            return extensibleClient;
        });
        client = dnpContextRx.worldview().extensible(EXPECTED_TYPE);
    }

    @Test
    public void testUpsertReturnsExpectedResponse() {
        WriteResult actual = client.upsert("payload", writeContext).blockingGet();

        assertNotNull(actual);
        assertNotNull(actual.responseMetadata());
        Mockito.verify(contextLogger).info("ExtensibleClient upsert request called  for type: " + EXPECTED_TYPE);
    }

    @Test
    public void testDeleteReturnsExpectedResponse() {
        DeleteResult actual = client.delete("id-1", writeContext).blockingGet();

        assertNotNull(actual);
        assertNotNull(actual.keys());
        Mockito.verify(contextLogger).info("ExtensibleClient delete request called  for type: " + EXPECTED_TYPE);
    }

    @Test
    public void testGetReturnsExpectedResponse() {
        ReadResult actual = client.get("id-1", readContext).blockingGet();

        assertNotNull(actual);
        assertNotNull(actual.responseMetadata());
        Mockito.verify(contextLogger).info("ExtensibleClient get request called  for type: " + EXPECTED_TYPE);
    }

    @Test
    public void testSearchReturnsExpectedResponse() {
        SearchResult actual = client.search(new Query(), readContext).blockingGet();

        assertNotNull(actual);
        assertNotNull(actual.responseMetadata());
        Mockito.verify(contextLogger).info("ExtensibleClient search request called  for type: " + EXPECTED_TYPE);
    }

}
