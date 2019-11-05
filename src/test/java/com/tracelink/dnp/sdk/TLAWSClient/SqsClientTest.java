package com.tracelink.dnp.sdk.TLAWSClient;

import com.tracelink.dnp.api.context.Context;
import com.tracelink.dnp.api.context.SQSClient;
import com.tracelink.dnp.sdk.awsclient.sqsutils.SQSSubscriberIml;
import com.tracelink.dnp.sdk.awsclient.sqsutils.SqsRequestQueuePollingTask;
import com.tracelink.dnp.sdk.awsclient.sqsutils.ThreadHelper;
import com.tracelink.dnp.utils.functional.Try;
import io.vertx.core.logging.Logger;
import io.vertx.core.logging.LoggerFactory;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;
import software.amazon.awssdk.services.sqs.model.Message;
import software.amazon.awssdk.services.sqs.model.ReceiveMessageRequest;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.function.Function;

import static java.lang.String.format;
import static org.junit.Assert.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.isA;
import static org.powermock.api.mockito.PowerMockito.mock;
import static org.powermock.api.mockito.PowerMockito.when;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
@PrepareForTest({SqsRequestQueuePollingTask.class})
public class SqsClientTest {

    private static final int NO_OF_MESSAGES = 100;
    private static Function function;
    private static Void voidOb;
    private static ReceiveMessageRequest request;
    private static SQSSubscriberIml.SQSSubscriberMetrics metrics;
    private static ConcurrentHashMap<String, Integer> errorCounter;
    private static SQSClient sqsClient;
    protected final Logger logger = LoggerFactory.getLogger(SqsRequestQueuePollingTask.class);


    @BeforeClass
    public static void before() {
        System.out.println("*************************************************************");
        System.out.println(format("**** Begin Test %s", SqsRequestQueuePollingTask.class.getSimpleName()));
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
        ThreadHelper.setExecutorService(Executors.newFixedThreadPool(10));
        function = mock(Function.class);
        voidOb = mock(Void.class);
        request = ReceiveMessageRequest.builder()
                          .queueUrl("TestQueue")
                          .waitTimeSeconds(10)
                          .maxNumberOfMessages(10)
                          .build();
        errorCounter = new ConcurrentHashMap<String, Integer>();


        when(function.apply(any()))
                .thenReturn(Try.of(() -> voidOb));


    }

    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.println(format("**** End Test %s", SqsRequestQueuePollingTask.class.getSimpleName()));
        System.out.println("*************************************************************");
    }

    @Test(timeout = 3000)
    public void testSqsPollerSuccess() {
        metrics = new SQSSubscriberIml.SQSSubscriberMetrics();
        sqsClient = mock(SQSClient.class);
        List<Message> listOfMessages = new ArrayList<>();

        for (int i = 0; i < NO_OF_MESSAGES; i++) {
            Message message = Message.builder()
                                      .body("TestMessage")
                                      .messageId(String.valueOf(i))
                                      .build();
            listOfMessages.add(message);
        }

        when(sqsClient.getMessagesFromSQS(isA(ReceiveMessageRequest.class), isA(Integer.class)))
                .thenReturn(listOfMessages);


        SqsRequestQueuePollingTask.pollAndProcess(request, sqsClient, 0, metrics, function, errorCounter)
                .doOnComplete(() -> assertEquals( metrics.msgPolled.get(), NO_OF_MESSAGES))
                .doOnComplete(() -> assertEquals( metrics.msgDeleted.get(), NO_OF_MESSAGES))
                .blockingGet();
    }

    @Test(timeout = 3000)
    public void testSqsPollerFailure() {
        metrics = new SQSSubscriberIml.SQSSubscriberMetrics();
        sqsClient = mock(SQSClient.class);
        List<Message> listOfMessages = new ArrayList<>();

        for (int i = 0; i < NO_OF_MESSAGES; i++) {
            Message message = Message.builder()
                                      .body("TestMessage")
                                      .messageId(String.valueOf(i))
                                      .build();
            listOfMessages.add(message);
        }

        when(sqsClient.getMessagesFromSQS(isA(ReceiveMessageRequest.class), isA(Integer.class)))
                .thenThrow(new RuntimeException("No connection to AWS"));


        SqsRequestQueuePollingTask.pollAndProcess(request, sqsClient, 0, metrics, function, errorCounter)
                .doOnComplete(() -> assertEquals( metrics.msgPolled.get(), 0))
                .test()
                .assertNoErrors();
    }

    @Test(timeout = 3000)
    public void testSqsPollerNoMsgs() {
        metrics = new SQSSubscriberIml.SQSSubscriberMetrics();
        sqsClient = mock(SQSClient.class);
        List<Message> listOfMessages = new ArrayList<>();
        when(sqsClient.getMessagesFromSQS(isA(ReceiveMessageRequest.class), isA(Integer.class)))
                .thenReturn(listOfMessages);


        SqsRequestQueuePollingTask.pollAndProcess(request, sqsClient, 0, metrics, function, errorCounter)
                .doOnComplete(() -> assertEquals( metrics.msgPolled.get(), 0))
                .test()
                .assertNoErrors();
    }

    @Test(timeout = 3000)
    public void testSqsPollerErrorProcessing() {
        metrics = new SQSSubscriberIml.SQSSubscriberMetrics();
        sqsClient = mock(SQSClient.class);
        List<Message> listOfMessages = new ArrayList<>();

        for (int i = 0; i < NO_OF_MESSAGES; i++) {
            Message message = Message.builder()
                                      .body("TestMessage")
                                      .messageId(String.valueOf(i))
                                      .build();
            listOfMessages.add(message);
        }
        when(sqsClient.getMessagesFromSQS(isA(ReceiveMessageRequest.class), isA(Integer.class)))
                .thenReturn(listOfMessages);

        when(function.apply(any()))
                .thenReturn(Try.failure(new RuntimeException("Faild to process msg")));

        SqsRequestQueuePollingTask.pollAndProcess(request, sqsClient, 1, metrics, function, errorCounter)
                .doOnComplete(() -> assertEquals( metrics.msgPolled.get(), NO_OF_MESSAGES))
                .doOnComplete(() -> assertEquals( metrics.msgDeleted.get(), NO_OF_MESSAGES))
                .blockingGet();
    }

}
