/*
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
*/

package com.tracelink.tde.sdk.eventHandlers.testClasses;


import com.tracelink.tde.api.TLEventHandler;
import com.tracelink.tde.api.context.Context;
import com.tracelink.tde.api.context.S3Client;
import com.tracelink.tde.api.exceptions.HttpCodedException;
import com.tracelink.tde.sdk.annotations.testCases.schema.HelloResponseSchema;
import com.tracelink.tde.sdk.annotations.testCases.schema.HelloSchema;
import com.tracelink.tde.sdk.awsclient.TLS3Client;
import com.tracelink.tde.sdk.awsclient.TLS3ClientRegistry;
import com.tracelink.tde.sdk.awsclient.TLSqsClient;
import com.tracelink.tde.sdk.awsclient.TLSqsClientRegistry;

import java.util.List;

@com.tracelink.tde.api.annotation.TLHandler(
        input = "demo:hello-request:v1",
        output = "app1:testSchema-response:v1"
)
public class TestEventHandler extends TLEventHandler<HelloSchema, HelloResponseSchema> {
    public void preRegister(Context context)  {
        //context.client().awsClient()
        //System.out.println(sqsClient.getMessage("https://sqs.us-east-1.amazonaws.com/784305890469/TigerPlatformQueue"));
        //TLS3ClientRegistry.setS3Client(new TLS3Client());
        TLSqsClientRegistry.setSqsClient(new TLSqsClient());
        System.out.println("In Preregister");
    }

    public HelloResponseSchema processEvent(Context context, HelloSchema inputMessage) throws HttpCodedException{
        System.out.println("Have a message");
        final HelloResponseSchema helloResponseSchema = new HelloResponseSchema();
        List<String> message = context.client().awsClient().sqsClient().getMessage("tiger-team-codepipeline-queue");
        for (var msg: message) {
            String[] split = msg.split(",");
            for (var str : split) {
                System.out.println(" hey String " + str);
            }
        }
        /*for (var str: message) {
            System.out.println(str.split(","));
            System.out.println("length of message " + message.size());
        }*/
        //byte[] object = context.client().awsClient().s3Client().getObject("silver-dsnp", "microservices/metadatamodel/schemas/events/");
        /*for(var ab : object){
            System.out.println(ab);
        }*/
        //System.out.println(object);
        helloResponseSchema.setMessage("Hello: " + inputMessage.getMessage() );
        return helloResponseSchema;
    }

        public void preDestroy(Context context) {
        System.out.println("In Predestroy");
    }
}

