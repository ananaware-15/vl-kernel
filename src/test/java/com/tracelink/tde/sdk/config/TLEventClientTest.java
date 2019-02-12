package com.tracelink.tde.sdk.config;

import com.tracelink.tde.api.TLObject;
import com.tracelink.tde.api.context.Context;
import com.tracelink.tde.sdk.context.DefaultContext;
import com.tracelink.tde.sdk.event.client.TLEventClient;
import com.tracelink.tde.sdk.models.ContextV1;
import com.tracelink.tde.sdk.models.RequestHeaderV1;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.core.eventbus.EventBus;
import junit.framework.TestCase;
//import mockit.Injectable;
//import mockit.Mock;
//import mockit.Mocked;
import org.junit.Test;

import java.util.Date;
import java.util.UUID;

/**
 * @author bsingh
 * @Date 2/11/19
 */
public class TLEventClientTest extends TestCase {
    /*
    private Vertx vertx= Vertx.vertx();

    @Injectable ContextV1 context;
    @Injectable TLObject tlObject;

//    @Before
    public DefaultContext setup() {
        RequestHeaderV1 header = new RequestHeaderV1();
        ContextV1 contextV1 = new ContextV1();

        // TODO Discussion to be done on handling the AUTHZ Token

        contextV1.withAuthzToken("Authz")
                .withEventId(UUID.randomUUID().toString())
                .withOwnerId(UUID.randomUUID().toString())
                .withPublisher(UUID.randomUUID().toString())
                .withTimestamp(new Date().getTime());

        header.withEventName("testtopic")
                .withEventVersion("v1")
                .withContext(contextV1)
                .withLicensePlate("567hhh")
                .withLocalizationCode("us")
                .withIsMock(true);
        return new DefaultContext(header);
    }

    @Test
    public void testEventBus() {

        EventBus eventBus = vertx.eventBus();
//        vertx =
        TLEventClient eventClient = new TLEventClient(vertx);
        Context contextV1= (Context)setup();
        RequestHeaderV1 requestHeaderV1 = new RequestHeaderV1();
        eventClient.sendRX("hello", (Context) contextV1, tlObject);
        eventBus.consumer("hello",resp->{
            System.out.println("resp"+resp);
        });
    }
    */
}
