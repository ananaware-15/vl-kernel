package com.tracelink.dnp.sdk.handlers.events;

import com.tracelink.dnp.api.context.DnpContext;
import com.tracelink.dnp.api.handlers.events.DnpEventHandler;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.models.HelloRequest;
import com.tracelink.dnp.sdk.models.HelloResponse;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.core.eventbus.EventBus;
import org.junit.Before;
import org.junit.Test;
import org.mockito.Mock;
import org.powermock.api.mockito.PowerMockito;

import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicReference;

import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.nullValue;
import static org.junit.Assert.assertThat;

public class DnpEventProcessorBuilderTest {

    @Mock
    private Vertx vertx;

    @Before
    public void beforeEach() {
        io.vertx.core.json.JsonObject jsonObject = new io.vertx.core.json.JsonObject();
        jsonObject.put("deploymentName", "dep1");
        jsonObject.put("provider", "tracelink");
        jsonObject.put("moduleName", "module-unit-test");
        jsonObject.put("buildName", "build1");
        jsonObject.put("appName", "app1");

        ModuleContext.initialize(jsonObject);

        vertx = PowerMockito.mock(Vertx.class);
        EventBus eventBus = PowerMockito.mock(EventBus.class);
        PowerMockito.when(vertx.eventBus()).thenReturn(eventBus);
    }

    @Test
    public void testMissing() {
        new DnpEventProcessorBuilder()
                .withVertx(null)
                .withThreadPool(Executors.newFixedThreadPool(1))
                .withModuleConfig(new JsonObject())
                .build()
                .test()
                .assertError(ex -> ex instanceof IllegalArgumentException
                        && ex.getMessage().contains("vertx")
                        && ex.getMessage().contains("eventHandler"));
    }

    @Test
    public void testSuccess() {
        AtomicReference<DnpEventProcessor> processorRef = new AtomicReference<>();

        new DnpEventProcessorBuilder()
                .withVertx(vertx)
                .withThreadPool(Executors.newFixedThreadPool(1))
                .withModuleConfig(new JsonObject())
                .withLicensePlate("12345")
                .withEventHandler(new MyDnpEventHandler())
                .build()
                .doOnSuccess(processorRef::set)
                .test()
                .assertNoErrors();

        DnpEventProcessor processor = processorRef.get();
        assertThat(processor, is(not(nullValue())));
        assertThat(processor.getPrefix(), is("dep1:tracelink:module-unit-test:build1:app1:"));
    }

    private static class MyDnpEventHandler
            extends DnpEventHandler<HelloRequest, HelloResponse> {

        @Override
        public Try<HelloResponse> processEvent(DnpContext context, HelloRequest event) {
            return null;
        }
    }
}
