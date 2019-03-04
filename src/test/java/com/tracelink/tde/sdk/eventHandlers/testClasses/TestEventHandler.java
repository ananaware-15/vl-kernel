package com.tracelink.tde.sdk.eventHandlers.testClasses;


import com.google.common.base.Predicates;
import com.google.common.collect.Collections2;
import com.tracelink.tde.api.TLEventHandler;
import com.tracelink.tde.api.context.Context;
import com.tracelink.tde.api.exceptions.HttpCodedException;
import com.tracelink.tde.sdk.annotations.testCases.schema.HelloResponseSchema;
import com.tracelink.tde.sdk.annotations.testCases.schema.HelloSchema;
import com.tracelink.tde.sdk.awsclient.TLSqsClient;
import com.tracelink.tde.sdk.awsclient.TLSqsClientRegistry;
import io.vertx.core.json.DecodeException;
import io.vertx.core.json.Json;
import org.apache.commons.collections.map.MultiValueMap;
import software.amazon.awssdk.services.sqs.model.Message;
import software.amazon.awssdk.services.sqs.model.ReceiveMessageRequest;

import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.stream.Collectors;

@com.tracelink.tde.api.annotation.TLHandler(
        input = "demo:hello-request:v1",
        output = "app1:testSchema-response:v1"
)
public class TestEventHandler extends TLEventHandler<HelloSchema, HelloResponseSchema> {
    public void preRegister(Context context)  {
        TLSqsClientRegistry.setSqsClient(new TLSqsClient());
        System.out.println("In Preregister");
    }

    public HelloResponseSchema processEvent(Context context, HelloSchema inputMessage) throws HttpCodedException{

       /* MultiValueMap map = new MultiValueMap();
        map.put("a", "build/output/tdeproject-k8factory-1.0.0-SNAPSHOT.jar");
        map.put("a", "build/output/tdeproject-k8factory-1.0.0-SNAPSHOT.jar");
        map.put("b", "c");
        map.put("b", "d");
        map.getCollection("a");
        Collection resul = Collections2.filter( map.getCollection("a"), Predicates.containsPattern("jar"));
        System.out.println(resul);*/

        System.out.println("Have a message");
        String requestQueueUrl ="https://sqs.us-east-1.amazonaws.com/784305890469/tiger-team-codepipeline-queue";

        ReceiveMessageRequest receiveMessageRequest = ReceiveMessageRequest.builder()
                .queueUrl(requestQueueUrl)
                .maxNumberOfMessages(10)
                .waitTimeSeconds(1)
                .build();

        final HelloResponseSchema helloResponseSchema = new HelloResponseSchema();
        List<Message> messages = context.client().awsClient().sqsClient().getMessage(receiveMessageRequest);
        SQSEvent sqsEvent;
        sqsEvent = Json.decodeValue(messages.get(0).body(), SQSEvent.class);

        String body = null;

        for(Message message: messages) {
//            boolean deleteEvent =false;
            if(message.body()!=null) {
                body = message.body();
            }
            try {
               sqsEvent = Json.decodeValue(body,SQSEvent.class);
                for (var recods: sqsEvent.getRecords())
                    System.out.println(recods.getS3().getObject().getKey());
                System.out.println(sqsEvent.getRecords());
                //deleteEvent = processMessage(sqsEvent);
            } catch(Exception e) {
                if(e instanceof DecodeException) {
                    throw new DecodeException();
                } else{
                    //log.error("failed to decode the message",e);
                }
            }

//            if(deleteEvent) {
//                ThreadHelper.getExecutorService().submit(new SqsDeleteTask(sqsMessage.getReceiptHandle(),requestQueueUrl));
//            }
        }
        helloResponseSchema.setMessage("Hello: " + inputMessage.getMessage() );
        return helloResponseSchema;
    }

    public void preDestroy(Context context) {
        System.out.println("In Predestroy");
    }
}

