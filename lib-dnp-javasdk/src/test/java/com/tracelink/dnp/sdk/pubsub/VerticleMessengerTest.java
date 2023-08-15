package com.tracelink.dnp.sdk.pubsub;

import com.tracelink.dnp.sdk.utils.VerticleMessengerBuilder;
import com.tracelink.dnp.sdk.utils.CountDownLatchHelper;
import com.tracelink.dnp.sdk.utils.VertxHelper;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Completable;
import io.reactivex.schedulers.Schedulers;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.hamcrest.Matchers.is;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThat;
import static org.junit.Assert.assertTrue;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
@PrepareForTest({Schedulers.class})
public class VerticleMessengerTest {

    private final AtomicInteger subCount = new AtomicInteger();
    private final AtomicReference<JsonObject> subData = new AtomicReference<>();
    private VerticleMessenger messenger;
    private CountDownLatchHelper latchHelper;

    @BeforeClass
    public static void beforeAll() {
        VertxHelper.init();
    }

    @AfterClass
    public static void afterAll() {
        VertxHelper.close();
    }

    @Before
    public void beforeEach() {
        subCount.set(0);
        subData.set(null);
        messenger = VerticleMessengerBuilder.builder()
                .withSubCompleteCallback(() -> latchHelper.countDown())
                .build(getClass());
    }

    @After
    public void afterEach() {
        messenger.close();
    }

    @Test
    public void testPublishSubscribe() {
        messenger.subscribe(VerticleTopic.APP_CONFIG_CHANGE, this::callback);

        // Publish a message on the subscription topic, verify it was received
        latchHelper = new CountDownLatchHelper(1);
        JsonObject data = new JsonObject().put(getClass().getSimpleName(), getClass().getName());
        messenger.publish(VerticleTopic.APP_CONFIG_CHANGE, data);
        assertTrue(latchHelper.await());
        assertThat(subCount.get(), is(1));
        assertThat(subData.get(), is(data));

        // Publish a message on a different topic, verify it was not received
        latchHelper.reset();
        JsonObject data2 = new JsonObject().put(getClass().getSimpleName(), "AllTheThings");
        messenger.publish(VerticleTopic.FILE_CONTENTS_CHANGE, data2);
        assertFalse(latchHelper.await(1, TimeUnit.SECONDS));
        assertThat(subCount.get(), is(1));
        assertThat(subData.get(), is(data));
    }

    @Test
    public void testUnsubscribe() {
        String subId = messenger.subscribe(VerticleTopic.APP_CONFIG_CHANGE, this::callback);

        // Publish a message on the subscription topic, verify it was received
        latchHelper = new CountDownLatchHelper(1);
        JsonObject data = new JsonObject().put(getClass().getSimpleName(), getClass().getName());
        messenger.publish(VerticleTopic.APP_CONFIG_CHANGE, data);
        assertTrue(latchHelper.await());
        assertThat(subCount.get(), is(1));
        assertThat(subData.get(), is(data));

        // Unsubscribe
        boolean unsub = messenger.unsubscribe(subId);
        assertThat(unsub, is(true));

        // Publish again, should not be received
        latchHelper.reset();
        messenger.publish(VerticleTopic.APP_CONFIG_CHANGE, data);
        assertFalse(latchHelper.await(1, TimeUnit.SECONDS));
        assertThat(subCount.get(), is(1));

        // Unsubscribe again should be false
        unsub = messenger.unsubscribe(subId);
        assertThat(unsub, is(false));
    }

    @Test
    public void testMultiThreadUnsubscribe() throws InterruptedException {
        int count = 10000;
        ExecutorService executor = Executors.newFixedThreadPool(1024);

        // Create a bunch of subscriptions at the same time
        List<String> subs = IntStream.range(0, count)
                .mapToObj(i -> CompletableFuture.supplyAsync(() -> multiSubscribe(i), executor))
                .map(CompletableFuture::join)
                .collect(Collectors.toList());

        // Unsubscribe at the same time
        subs.forEach(sub -> executor.submit(() -> messenger.unsubscribe(sub)));
        executor.shutdown();
        assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
    }

    @SuppressWarnings("ResultOfMethodCallIgnored")
    @Test
    public void testMultiPublish() {
        // Create a bunch of subscriptions on the same topic
        int count = 10;
        IntStream.range(0, count)
                .mapToObj(i -> messenger.subscribe(VerticleTopic.APP_CONFIG_CHANGE, this::callback))
                .collect(Collectors.toList());

        // Publish one message
        latchHelper = new CountDownLatchHelper(count);
        JsonObject data = new JsonObject().put(getClass().getSimpleName(), getClass().getName());
        messenger.publish(VerticleTopic.APP_CONFIG_CHANGE, data);
        assertTrue(latchHelper.await());

        // Make sure all subscriptions were called
        assertThat(subCount.get(), is(count));
        assertThat(subData.get(), is(data));
    }

    private String multiSubscribe(int idx) {
        return idx % 2 == 0
                ? messenger.subscribe(VerticleTopic.APP_CONFIG_CHANGE, this::callback)
                : messenger.subscribe(VerticleTopic.FILE_CONTENTS_CHANGE, this::callback2);
    }

    private Completable callback(JsonObject data) {
        return Completable.fromAction(() -> {
            subCount.incrementAndGet();
            subData.set(data);
        });
    }

    private Completable callback2(JsonObject data) {
        return Completable.fromAction(subCount::incrementAndGet);
    }
}
