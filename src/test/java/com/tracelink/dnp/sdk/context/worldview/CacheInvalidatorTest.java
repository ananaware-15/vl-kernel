package com.tracelink.dnp.sdk.context.worldview;

import com.tracelink.dnp.adminutils.test.UnitTestUtils;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.context.worldview.rx.MemcachedClientRxImpl;
import com.tracelink.wvcache.LockAcquisitionException;
import io.reactivex.Completable;
import org.junit.Test;
import org.mockito.Mockito;
import org.testcontainers.shaded.com.google.common.collect.ImmutableList;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.mock;

/**
 * Unit Test class for the {@link CacheInvalidator}
 */
public class CacheInvalidatorTest {

    private static final ContextLogger LOGGER = UnitTestUtils.createUnitTestLogger(CacheInvalidatorTest.class);
    public static final String CACHE_KEY = "cache-key";
    public static final String EMPTY_CACHE_KEY = "";
    public static final ImmutableList<String> CACHE_KEY_SET = ImmutableList.of("key1", "key2", "key3");
    public static final String ENTRY_DELETE_EXCEPTION_MSG = "Entry can't be deleted";
    public static final String LOCK_ACQUISITION_EXCEPTION_MSG = "Lock Acquisition Exception";

    private final MemcachedClientRxImpl memcachedClientRx = mock(MemcachedClientRxImpl.class);
    private final CacheInvalidator cacheInvalidator = CacheInvalidator.newInstance(LOGGER);

    /**
     * Test a lockKey : Success case
     */
    @Test
    public void testLockKey_success() {
        Mockito.when(memcachedClientRx.lock(Mockito.anyString())).thenReturn(Completable.complete());
        cacheInvalidator.lockKey(memcachedClientRx, CACHE_KEY)
                .doOnSuccess(result -> assertTrue(result.getSuccess()))
                .test()
                .assertNoErrors();
    }

    /**
     * Test a MarkAsDirty : Success case
     */
    @Test
    public void testMarkAsDirty_success_withExpiryTime() {
        Mockito.when(memcachedClientRx.lock(Mockito.anyString(),Mockito.anyInt())).thenReturn(Completable.complete());
        cacheInvalidator.lockKey(memcachedClientRx, CACHE_KEY, 3)
                .doOnSuccess(result -> assertTrue(result.getSuccess()))
                .test()
                .assertNoErrors();
    }
    /**
     * Test a lockKey : Key is empty
     */
    @Test
    public void testLockKey_cacheEmptyKey() {
        cacheInvalidator.lockKey(memcachedClientRx, EMPTY_CACHE_KEY)
                .doOnSuccess(result -> assertEquals(CacheInvalidator.Result.EMPTY, result))
                .test()
                .assertNoErrors();
    }

    /**
     * Test a MarkAsDirty : Key is empty
     */
    @Test
    public void testMarkAsDirty_cacheEmptyKey_withExpiryTime() {
        cacheInvalidator.lockKey(memcachedClientRx, EMPTY_CACHE_KEY, 3)
                .doOnSuccess(result -> assertEquals(CacheInvalidator.Result.EMPTY, result))
                .test()
                .assertNoErrors();
    }

    /**
     * Test a lockKey : Lock error
     */
    @Test
    public void testLockKey_lockError() {
        Mockito.when(memcachedClientRx.lock(Mockito.anyString()))
                .thenReturn(Completable.error(new LockAcquisitionException(LOCK_ACQUISITION_EXCEPTION_MSG)));
        cacheInvalidator.lockKey(memcachedClientRx, CACHE_KEY)
                .doOnError(error -> assertTrue(error instanceof LockAcquisitionException))
                .test()
                .assertNoErrors();
    }

    /**
     * Test a MarkAsDirty : Lock error
     */
    @Test
    public void testMarkAsDirty_lockError_withExpiryTime() {
        Mockito.when(memcachedClientRx.lock(Mockito.anyString(),Mockito.anyInt()))
                .thenReturn(Completable.error(new LockAcquisitionException(LOCK_ACQUISITION_EXCEPTION_MSG)));
        cacheInvalidator.lockKey(memcachedClientRx, CACHE_KEY,3)
                .doOnError(error -> assertTrue(error instanceof LockAcquisitionException))
                .test()
                .assertNoErrors();
    }

    /**
     * Test a lockKeys for multiple keys
     */
    @Test
    public void testLockKeys_multipleKeys() {
        Mockito.when(memcachedClientRx.lock(Mockito.anyString())).thenReturn(Completable.complete());
        cacheInvalidator.lockKeys(memcachedClientRx, CACHE_KEY_SET).toList()
                .doOnSuccess(resultList -> {
                    assertEquals(CACHE_KEY_SET.size(), resultList.size());
                    resultList.forEach(result -> assertTrue(result.getSuccess()));
                })
                .test()
                .assertNoErrors();
    }

    /**
     * Test a MarkAsDirty for multiple keys
     */
    @Test
    public void testMarkAsDirty_multipleKeys_withExpiryTime() {
        Mockito.when(memcachedClientRx.lock(Mockito.anyString(),Mockito.anyInt())).thenReturn(Completable.complete());
        cacheInvalidator.lockKeys(memcachedClientRx, CACHE_KEY_SET,3).toList()
                .doOnSuccess(resultList -> {
                    assertEquals(CACHE_KEY_SET.size(), resultList.size());
                    resultList.forEach(result -> assertTrue(result.getSuccess()));
                })
                .test()
                .assertNoErrors();
    }

    /**
     * Test invalidateKey : Success case
     */
    @Test
    public void testInvalidateKey_success() {
        Mockito.when(memcachedClientRx.delete(Mockito.anyString())).thenReturn(Completable.complete());
        cacheInvalidator.invalidateKey(memcachedClientRx, CACHE_KEY)
                .doOnSuccess(result -> assertTrue(result.getSuccess()))
                .test()
                .assertNoErrors();
    }

    /**
     * Test invalidateKey : Key is empty
     */
    @Test
    public void testInvalidateKey_cacheEmptyKey() {
        cacheInvalidator.invalidateKey(memcachedClientRx, EMPTY_CACHE_KEY)
                .doOnSuccess(result -> assertEquals(CacheInvalidator.Result.EMPTY, result))
                .test()
                .assertNoErrors();
    }

    /**
     * Test invalidateKey : delete error
     */
    @Test
    public void testInvalidateKey_deleteError() {
        Mockito.when(memcachedClientRx.delete(Mockito.anyString()))
                .thenReturn(Completable.error(new Exception(ENTRY_DELETE_EXCEPTION_MSG)));
        cacheInvalidator.invalidateKey(memcachedClientRx, CACHE_KEY)
                .doOnError(error -> assertTrue(error instanceof Exception))
                .test()
                .assertNoErrors();
    }

    /**
     * Test invalidateKeys for multiple keys
     */
    @Test
    public void testInvalidateKeys_multipleKeys() {
        Mockito.when(memcachedClientRx.delete(Mockito.anyString())).thenReturn(Completable.complete());
        cacheInvalidator.invalidateKeys(memcachedClientRx, CACHE_KEY_SET).toList()
                .doOnSuccess(resultList -> {
                    assertEquals(CACHE_KEY_SET.size(), resultList.size());
                    resultList.forEach(result -> assertTrue(result.getSuccess()));
                })
                .test()
                .assertNoErrors();
    }

    /**
     * Test invalidateOne : Success case
     */
    @Test
    public void testInvalidateOne_success() {
        Mockito.when(memcachedClientRx.lockAndDelete(Mockito.anyString())).thenReturn(Completable.complete());
        cacheInvalidator.invalidateOne(memcachedClientRx, CACHE_KEY)
                .doOnSuccess(result -> assertTrue(result.getSuccess()))
                .test()
                .assertNoErrors();
    }

    /**
     * Test invalidateOne : Key is empty
     */
    @Test
    public void testInvalidateOne_cacheEmptyKey() {
        cacheInvalidator.invalidateOne(memcachedClientRx, EMPTY_CACHE_KEY)
                .doOnSuccess(result -> assertEquals(CacheInvalidator.Result.EMPTY, result))
                .test()
                .assertNoErrors();
    }

    /**
     * Test invalidateOne : delete error
     */
    @Test
    public void testInvalidateOne_deleteError() {
        Mockito.when(memcachedClientRx.lockAndDelete(Mockito.anyString()))
                .thenReturn(Completable.error(new Exception(ENTRY_DELETE_EXCEPTION_MSG)));
        cacheInvalidator.invalidateOne(memcachedClientRx, CACHE_KEY)
                .doOnError(error -> assertTrue(error instanceof Exception))
                .test()
                .assertNoErrors();
    }

    /**
     * Test invalidate many
     */
    @Test
    public void testInvalidateMany_success() {
        Mockito.when(memcachedClientRx.lockAndDelete(Mockito.anyString())).thenReturn(Completable.complete());
        cacheInvalidator.invalidateMany(memcachedClientRx, CACHE_KEY_SET).toList()
                .doOnSuccess(resultList -> {
                    assertEquals(CACHE_KEY_SET.size(), resultList.size());
                    resultList.forEach(result -> assertTrue(result.getSuccess()));
                })
                .test()
                .assertNoErrors();
    }

}