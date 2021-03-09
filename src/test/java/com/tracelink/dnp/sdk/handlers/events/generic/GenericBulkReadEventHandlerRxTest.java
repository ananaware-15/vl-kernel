package com.tracelink.dnp.sdk.handlers.events.generic;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.worldview.rx.TLDBClientRx;
import com.tracelink.dnp.api.context.worldview.rx.WorldviewClientRx;
import com.tracelink.dnp.api.context.worldview.tldb.context.ReadContext;
import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.sdk.context.worldview.TLDBDelegator;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import io.reactivex.Single;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.Mockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.util.List;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.is;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.argThat;
import static org.powermock.api.mockito.PowerMockito.mock;
import static org.powermock.api.mockito.PowerMockito.when;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PrepareForTest({TLDBDelegator.class})
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
public class GenericBulkReadEventHandlerRxTest {
    @Mock
    protected DnpContextRx context;

    @Mock
    protected ContextLogger contextLogger;

    @Mock
    protected TLDBClientRx tldbClientRx;

    @Before
    public void beforeEach() {
        context = mock(DnpContextRx.class);

        contextLogger = mock(ContextLogger.class);
        when(context.log()).thenReturn(contextLogger);

        WorldviewClientRx worldviewClientRx = mock(WorldviewClientRx.class);
        when(context.worldview()).thenReturn(worldviewClientRx);

        tldbClientRx = mock(TLDBClientRx.class);
        when(worldviewClientRx.tldb()).thenReturn(tldbClientRx);
    }

    @Test
    public void processEventMissingId() {
        String dataObject = "MockMe";
        GenericBulkReadEventHandlerRx handler = new GenericBulkReadEventHandlerRx(dataObject);

        GenericTLObject event = new GenericTLObject();

        handler.processEvent(context, event).test().assertError(e -> {
            assertTrue(e instanceof IllegalArgumentException);
            assertEquals("'id' missing", e.getMessage());
            return true;
        });

        ArgumentCaptor<String> msgCaptor = ArgumentCaptor.forClass(String.class);
        ArgumentCaptor<Throwable> exCaptor = ArgumentCaptor.forClass(Throwable.class);
        Mockito.verify(contextLogger).error(msgCaptor.capture(), exCaptor.capture());
        assertThat(msgCaptor.getValue(), is("Failed to perform generic BULK_READ operation on " + dataObject));
        assertThat(exCaptor.getValue().getMessage(), is("'id' missing"));
    }

    @Test
    public void processEventInvalidIdType() {
        String dataObject = "MockMe";
        GenericBulkReadEventHandlerRx handler = new GenericBulkReadEventHandlerRx(dataObject);

        GenericTLObject event = new GenericTLObject()
                .with("id", "123");

        handler.processEvent(context, event).test().assertError(e -> {
            assertTrue(e instanceof IllegalArgumentException);
            assertEquals("'id' must be an array", e.getMessage());
            return true;
        });

        ArgumentCaptor<String> msgCaptor = ArgumentCaptor.forClass(String.class);
        ArgumentCaptor<Throwable> exCaptor = ArgumentCaptor.forClass(Throwable.class);
        Mockito.verify(contextLogger).error(msgCaptor.capture(), exCaptor.capture());
        assertThat(msgCaptor.getValue(), is("Failed to perform generic BULK_READ operation on " + dataObject));
        assertThat(exCaptor.getValue().getMessage(), is("'id' must be an array"));
    }

    @Test
    public void processEventTLDBError() {
        String dataObject = "MockMe";
        GenericBulkReadEventHandlerRx handler = new GenericBulkReadEventHandlerRx(dataObject);

        String id1 = "123";
        List<String> ids = List.of(id1);
        GenericTLObject event = new GenericTLObject()
                .with("id", ids);

        Exception tldbError = new Exception("very bad error");

        when(tldbClientRx.getMany(argThat(l -> l.contains(dataObject + "#" + id1)
                ), any(ReadContext.class)))
                .thenReturn(Single.error(tldbError));

        handler.processEvent(context, event).test().assertError(e -> {
            assertTrue(e instanceof InternalServerErrorException);
            assertEquals("Failed operation getMany on [[" + id1 + "]], Error: " + tldbError.getMessage(),
                    e.getMessage());
            return true;
        });

        ArgumentCaptor<String> msgCaptor = ArgumentCaptor.forClass(String.class);
        ArgumentCaptor<Throwable> exCaptor = ArgumentCaptor.forClass(Throwable.class);
        Mockito.verify(contextLogger).error(msgCaptor.capture(), exCaptor.capture());
        assertThat(msgCaptor.getValue(), is("Failed to perform generic BULK_READ operation on " + dataObject));
        assertThat(exCaptor.getValue().getMessage(), is("Failed operation getMany on [[" + id1 + "]], Error: "
                + tldbError.getMessage()));
    }

    // TODO: processEventSuccess
}
