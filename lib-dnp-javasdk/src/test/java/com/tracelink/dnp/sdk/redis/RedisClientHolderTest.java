package com.tracelink.dnp.sdk.redis;

import com.tracelink.redisclient.utils.RedisEnvironment;
import io.vertx.reactivex.core.Vertx;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.Mock;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;
import org.powermock.reflect.Whitebox;

import java.util.Map;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
@PrepareForTest({RedisEnvironment.class})
public class RedisClientHolderTest {

    @Mock
    private Vertx vertx;

    @Before
    public void beforeEach() {
        vertx = PowerMockito.mock(Vertx.class);

        PowerMockito.mockStatic(RedisEnvironment.class);
        PowerMockito.when(RedisEnvironment.getRedisAddr()).thenReturn("localhost");
        PowerMockito.when(RedisEnvironment.getRedisPort()).thenReturn(42);
    }

    @SuppressWarnings("InstantiationOfUtilityClass")
    @Test
    public void testGetInstance() {
        RedisClient client0 = RedisClientHolder.getInstance(vertx);
        assertThat(client0, is(notNullValue()));

        RedisClient client1 = RedisClientHolder.getInstance(vertx);
        assertThat(client1, is(notNullValue()));

        assertThat(client0, is(client1));

        // Internal map should only have 1 entry
        Map<?, ?> instanceMap = Whitebox.getInternalState(new RedisClientHolder(), "INSTANCE_MAP", RedisClientHolder.class);
        assertThat(instanceMap.size(), is(1));
    }
}
