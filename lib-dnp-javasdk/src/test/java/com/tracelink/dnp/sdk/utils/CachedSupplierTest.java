package com.tracelink.dnp.sdk.utils;

import org.junit.Test;

import java.util.concurrent.atomic.AtomicInteger;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.is;

public class CachedSupplierTest {

    @Test
    public void testGet() {
        AtomicInteger data = new AtomicInteger(0);
        CachedSupplier<AtomicInteger> supplier = new CachedSupplier<>(() -> {
            data.getAndIncrement();
            return data;
        });

        AtomicInteger value = supplier.get();
        assertThat(value.get(), is(1));

        // Get it again, the supplier should return the cached version and not call the supplier
        AtomicInteger newValue = supplier.get();
        assertThat(newValue.get(), is(1));
    }

    @Test
    public void testInvalidate() {
        AtomicInteger data = new AtomicInteger(0);
        CachedSupplier<AtomicInteger> supplier = new CachedSupplier<>(() -> {
            data.getAndIncrement();
            return data;
        });

        AtomicInteger value = supplier.get();
        assertThat(value.get(), is(1));

        // Invalidate the cached value
        supplier.invalidate();

        // Get it again; since the cache is invalidated the supplier should be called again
        AtomicInteger newValue = supplier.get();
        assertThat(newValue.get(), is(2));
    }
}
