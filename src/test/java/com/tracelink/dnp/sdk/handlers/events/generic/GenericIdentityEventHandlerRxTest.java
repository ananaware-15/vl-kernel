package com.tracelink.dnp.sdk.handlers.events.generic;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.sdk.context.worldview.TLDBDelegator;
import com.tracelink.dnp.sdk.models.GenericTLObject;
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

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.is;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import static org.powermock.api.mockito.PowerMockito.mock;
import static org.powermock.api.mockito.PowerMockito.when;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PrepareForTest({TLDBDelegator.class})
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
public class GenericIdentityEventHandlerRxTest {
    @Mock
    protected DnpContextRx context;

    @Mock
    protected ContextLogger contextLogger;

    @Before
    public void beforeEach() {
        context = mock(DnpContextRx.class);

        contextLogger = mock(ContextLogger.class);
        when(context.log()).thenReturn(contextLogger);
    }

    @Test
    public void processEventMissingId() {
        String dataObject = "MockMe";
        GenericIdentityEventHandlerRx handler = new GenericIdentityEventHandlerRx(dataObject);

        GenericTLObject event = new GenericTLObject();

        handler.processEvent(context, event).test().assertError(e -> {
            assertTrue(e instanceof IllegalArgumentException);
            assertEquals("'id' missing", e.getMessage());
            return true;
        });

        ArgumentCaptor<String> msgCaptor = ArgumentCaptor.forClass(String.class);
        ArgumentCaptor<Throwable> exCaptor = ArgumentCaptor.forClass(Throwable.class);
        Mockito.verify(contextLogger).error(msgCaptor.capture(), exCaptor.capture());
        assertThat(msgCaptor.getValue(), is("Failed to perform generic IDENTITY operation on " + dataObject));
        assertThat(exCaptor.getValue().getMessage(), is("'id' missing"));
    }

    @Test
    public void processEventSuccess() {
        String dataObject = "MockMe";
        GenericIdentityEventHandlerRx handler = new GenericIdentityEventHandlerRx(dataObject);

        String id = "123";
        GenericTLObject event = new GenericTLObject()
                .with("id", id);

        handler.processEvent(context, event).test()
                .assertValue(r -> {
                    String identity = (String) r.get("identity");
                    assertNotNull(identity);
                    assertEquals(dataObject + id, identity);
                    return true;
                })
                .assertNoErrors();

        ArgumentCaptor<String> msgCaptor = ArgumentCaptor.forClass(String.class);
        ArgumentCaptor<Throwable> exCaptor = ArgumentCaptor.forClass(Throwable.class);
        Mockito.verify(contextLogger, Mockito.times(0))
                .error(msgCaptor.capture(), exCaptor.capture());
    }
}
