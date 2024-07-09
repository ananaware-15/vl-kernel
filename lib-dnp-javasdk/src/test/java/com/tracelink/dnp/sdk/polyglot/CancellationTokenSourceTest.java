package com.tracelink.dnp.sdk.polyglot;

import com.tracelink.dnp.sdk.utils.TestUtils;
import org.apache.commons.lang3.RandomUtils;
import org.junit.Test;

import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.hamcrest.Matchers.is;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThat;
import static org.junit.Assert.assertTrue;

public class CancellationTokenSourceTest {

    @Test
    public void testGetSetToken() throws InterruptedException {
        int count = 5;
        List<CancellationToken> tokens = IntStream.range(0, count)
                .mapToObj(i -> new AtomicReferenceCancellationToken()).collect(Collectors.toList());

        CountDownLatch latch = new CountDownLatch(count);
        for (int i = 0; i < count; i++) {
            CancellationToken token = tokens.get(i);
            assertFalse(token.isCancelled());

            new Thread(() -> {
                assertNull(CancellationTokenSource.getToken());

                CancellationTokenSource.setToken(token);
                TestUtils.sleep(RandomUtils.nextInt(100, 500));

                CancellationToken savedToken = CancellationTokenSource.getToken();
                assertThat(savedToken, is(token));

                // Cancelling this token should be the same as cancelling the one outside the thread
                savedToken.cancel(new Exception("Expected"));
                assertTrue(token.isCancelled());

                latch.countDown();
            }).start();
        }

        boolean success = latch.await(10, TimeUnit.SECONDS);
        assertTrue(success);
    }

    @Test
    public void testRemoveToken() {
        CancellationToken token = new AtomicReferenceCancellationToken();
        CancellationTokenSource.setToken(token);
        assertEquals(token, CancellationTokenSource.getToken());

        CancellationTokenSource.removeToken();
        assertNull(CancellationTokenSource.getToken());
    }
}
