package com.tracelink.helloworld;

import com.tracelink.helloworld.handlers.HelloHandler;
import com.tracelink.schema.HelloRequest;
import com.tracelink.schema.HelloResponse;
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
