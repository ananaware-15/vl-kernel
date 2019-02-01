package com.tracelink.helloworld;

import com.tracelink.hello.response.HelloRequest;
import com.tracelink.hello.response.HelloResponse;
import com.tracelink.helloworld.mock.MockContext;
import junit.framework.TestCase;
import org.junit.Test;

public class TestSimpleMessage extends TestCase {

    @Test
    public void testSyncMessage()
    {

        HelloRequest req = new HelloRequest();
        req.setMessage("test");

        MockContext mockContext = new MockContext();


        HelloHandler helloHandler = new HelloHandler();
        helloHandler.onStart( mockContext );

        final HelloResponse resp = (HelloResponse) helloHandler.processEvent(mockContext, req);
        assertEquals("Hello:test", resp.getMessage() );


        helloHandler.onFinish( mockContext );

    }

}
