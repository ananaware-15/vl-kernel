package com.tracelink.dnp.sdk.pubsub;

import com.tracelink.dnp.sdk.utils.TestUtils;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Completable;
import io.reactivex.schedulers.Schedulers;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.hamcrest.Matchers.is;
import static org.junit.Assert.assertThat;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
@PrepareForTest({Schedulers.class})
public class VerticleMessengerTest {

    private final AtomicInteger subCount = new AtomicInteger();
    private final AtomicReference<JsonObject> subData = new AtomicReference<>();
    private VerticleMessenger messenger;

    @Before
    public void beforeEach() {
        TestUtils.setupThreading();

        subCount.set(0);
        subData.set(null);
        messenger = new VerticleMessenger();
    }

    @Test
    public void testPublishSubscribe() {
        messenger.subscribe(VerticleTopic.APP_CONFIG_CHANGE, this::callback);

        // Publish a message on the subscription topic, verify it was received
        JsonObject data = new JsonObject().put(getClass().getSimpleName(), getClass().getName());
        messenger.publish(VerticleTopic.APP_CONFIG_CHANGE, data);
        assertThat(subCount.get(), is(1));
        assertThat(subData.get(), is(data));

        // Publish a message on a different topic, verify it was not received
        JsonObject data2 = new JsonObject().put(getClass().getSimpleName(), "AllTheThings");
        messenger.publish(VerticleTopic.FILE_CONTENTS_CHANGE, data2);
        assertThat(subCount.get(), is(1));
        assertThat(subData.get(), is(data));
    }

    @Test
    public void testUnsubscribe() {
        String subId = messenger.subscribe(VerticleTopic.APP_CONFIG_CHANGE, this::callback);

        // Publish a message on the subscription topic, verify it was received
        JsonObject data = new JsonObject().put(getClass().getSimpleName(), getClass().getName());
        messenger.publish(VerticleTopic.APP_CONFIG_CHANGE, data);
        assertThat(subCount.get(), is(1));
        assertThat(subData.get(), is(data));

        // Unsubscribe
        boolean unsub = messenger.unsubscribe(subId);
        assertThat(unsub, is(true));

        // Publish again, should not be received
        messenger.publish(VerticleTopic.APP_CONFIG_CHANGE, data);
        assertThat(subCount.get(), is(1));

        // Unsubscribe again should be false
        unsub = messenger.unsubscribe(subId);
        assertThat(unsub, is(false));
    }

    private Completable callback(JsonObject data) {
        return Completable.fromAction(() -> {
            subCount.incrementAndGet();
            subData.set(data);
        });
    }
}
