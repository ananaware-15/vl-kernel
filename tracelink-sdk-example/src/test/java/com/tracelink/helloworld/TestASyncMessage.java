package com.tracelink.helloworld;

import com.tracelink.helloworld.handlers.ASyncHelloHandler;
import com.tracelink.schema.HelloRequest;
import com.tracelink.schema.HelloResponse;
import com.tracelink.helloworld.mock.MockContext;
import com.tracelink.sdk.TLObject;
import io.reactivex.Observable;
import junit.framework.TestCase;
import org.junit.Test;

public class TestASyncMessage extends TestCase {

    @Test
    public void testSyncMessage() throws InterruptedException {

        HelloRequest req = new HelloRequest();
        req.setMessage("test");

        MockContext mockContext = new MockContext();


        ASyncHelloHandler helloHandler = new ASyncHelloHandler();
        helloHandler.onStart( mockContext );

        TLObject[] resp = new TLObject[]{null};

        Observable<TLObject> observable = Observable.create( emiiter-> {
            Thread t = new Thread( ()-> {
                helloHandler.processEvent(mockContext, req, emiiter);
            });
            t.start();
        }  );

        observable.
            subscribe(
                (_resp) -> {
                    System.out.println("1");
                    resp[0] = (HelloResponse)_resp;
            }
        );
        System.out.println("2");

        while (resp[0] == null ){
            Thread.sleep(2);
        }

        assertEquals("Hello:test", ((HelloResponse)resp[0]).getMessage() );

        helloHandler.onFinish( mockContext );

    }

}
