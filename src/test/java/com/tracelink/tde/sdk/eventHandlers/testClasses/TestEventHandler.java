package com.tracelink.tde.sdk.eventHandlers.testClasses;


import com.tracelink.tde.api.TLEventHandler;
import com.tracelink.tde.api.TLLogger;
import com.tracelink.tde.api.context.Context;
import com.tracelink.tde.api.context.SQSClient;
import com.tracelink.tde.api.exceptions.HttpCodedException;
import com.tracelink.tde.sdk.annotations.testCases.schema.HelloResponseSchema;
import com.tracelink.tde.sdk.annotations.testCases.schema.HelloSchema;
import com.tracelink.tde.sdk.awsclient.TLSqsClient;
import com.tracelink.tde.sdk.awsclient.TLSqsClientRegistry;

import java.util.List;

@com.tracelink.tde.api.annotation.TLHandler(
        input = "demo:hello-request:v1",
        output = "app1:testSchema-response:v1"
)
public class TestEventHandler extends TLEventHandler<HelloSchema, HelloResponseSchema> {


    public void preRegister(Context context) {
        System.out.println("In Preregister");

    }

    public HelloResponseSchema processEvent(Context context, HelloSchema inputMessage) throws HttpCodedException {


        TLSqsClientRegistry.setSqsClient(new TLSqsClient());
        SQSClient sqsClient = (TLSqsClient) TLSqsClientRegistry.getClient();
        List<String> messages =
//                context.client().awsClient()
//                .sqsClient()
                sqsClient.getMessage("https://sqs.us-east-1.amazonaws.com/784305890469/TigerPlatformQueue");
        System.out.println("list is "+ messages);
        System.out.println("Have a message");

        final HelloResponseSchema helloResponseSchema = new HelloResponseSchema();
        helloResponseSchema.setMessage("Hello: " + inputMessage.getMessage() );
        return helloResponseSchema;
    }

    public void preDestroy(Context context) {
        System.out.println("In Predestroy");
    }
}
