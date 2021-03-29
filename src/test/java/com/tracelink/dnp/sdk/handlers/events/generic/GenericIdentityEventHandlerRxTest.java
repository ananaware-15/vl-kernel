package com.tracelink.dnp.sdk.handlers.events.generic;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.transport.EventClient;
import com.tracelink.dnp.sdk.context.cache.IdentityCache;
import com.tracelink.dnp.sdk.context.transport.EventClientImpl;
import com.tracelink.dnp.sdk.context.worldview.TLDBDelegator;
import com.tracelink.dnp.sdk.context.worldview.common.AwsHub;
import com.tracelink.dnp.sdk.context.worldview.utils.ElasticsearchUtils;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Single;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.ArgumentCaptor;
import org.mockito.BDDMockito;
import org.mockito.Matchers;
import org.mockito.Mock;
import org.mockito.Mockito;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.util.List;
import java.util.Map;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.is;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.*;
import static org.powermock.api.mockito.PowerMockito.mock;
import static org.powermock.api.mockito.PowerMockito.when;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PrepareForTest({TLDBDelegator.class, IdentityCache.class, GenericIdentityEventHandlerRx.class})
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
    public void processEventSuccess() throws JsonProcessingException {

        PowerMockito.mockStatic(IdentityCache.class);
        BDDMockito.given(IdentityCache.getIdentityAttributes(isA(String.class), 
                any(EventClient.class), 
                any(ContextLogger.class)))
                .willReturn(Try.success(List.of("attr1", "attr3_dataAttr1", "attr4_dataAttr3")));
        
        String dataObject = "MockMe";
        GenericIdentityEventHandlerRx handler = new GenericIdentityEventHandlerRx(dataObject);

        String id = "123";
        GenericTLObject event = new GenericTLObject()
                .with("id", id);

        var requestedObject = Map.of("attr1", "Big Bird",
                "attr2", "Cookie Monster",
                "attr3", Map.of("dataAttr1", "Elmo",
                        "dataAttr2", "Bert"),
                "attr4", Map.of("dataAttr3", "Grover"));

        var requestedObjectJsonString = new ObjectMapper().writeValueAsString(requestedObject);

        WvClientRx wvClientRxMock = Mockito.mock(WvClientRx.class);
        Mockito.when(wvClientRxMock.read(anyString(), anyString())).thenReturn(Single.just(requestedObjectJsonString));

        EventClient eventClientImplMock = Mockito.mock(EventClientImpl.class);

        GenericIdentityEventHandlerRx handlerSpy = Mockito.spy(handler);
        Mockito.doReturn(wvClientRxMock).when(handlerSpy).createWvClient(context);
        Mockito.doReturn(eventClientImplMock).when(handlerSpy).createEventClient();
        
        handlerSpy.processEvent(context, event).test()
                .assertValue(r -> {
                    String identity = (String) r.get("identity");
                    assertNotNull(identity);
                    assertEquals("Big Bird Elmo Grover", identity);
                    return true;
                })
                .assertNoErrors();

        ArgumentCaptor<String> msgCaptor = ArgumentCaptor.forClass(String.class);
        ArgumentCaptor<Throwable> exCaptor = ArgumentCaptor.forClass(Throwable.class);
        Mockito.verify(contextLogger, Mockito.times(0))
                .error(msgCaptor.capture(), exCaptor.capture());
    }
}
