package com.tracelink.helloworld;

import com.sdk.TLObject;
import com.tracelink.hello.response.HelloRequest;
import com.tracelink.hello.response.HelloResponse;
import com.tracelink.helloworld.mock.MockContext;
import io.reactivex.Observable;
import junit.framework.TestCase;
import org.junit.Test;

public class TestCreateProject extends TestCase {

    @Test
    public void testSyncMessage() throws InterruptedException {

        HelloRequest req = new HelloRequest();
        req.setMessage("test");

        MockContext mockContext = new MockContext();


        TDECreateProject tdeCreateProject = new TDECreateProject();
        tdeCreateProject.onStart( mockContext );

        TLObject[] resp = new TLObject[]{null};

        Observable<TLObject> observable = Observable.create( emiiter-> {
            Thread t = new Thread( ()-> {
                tdeCreateProject.processEvent(mockContext, req, emiiter);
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
            Thread.sleep(10);
        }

        assertEquals("Project created", ((HelloResponse)resp[0]).getMessage() );

        tdeCreateProject.onFinish( mockContext );

    }

}
