package com.tracelink.dnp.sdk.utils;

import io.vertx.reactivex.core.Vertx;
import org.mockito.Mockito;

import java.util.Objects;
import java.util.Optional;

public class VertxHelper {
    private static Vertx vertx;

    public static Vertx init() {
        vertx = Mockito.spy(Vertx.vertx());
        return vertx;
    }

    public static Vertx getVertx() {
        if (Objects.isNull(vertx)) {
            init();
        }
        return vertx;
    }

    public static void close() {
        Optional.ofNullable(vertx).ifPresent(Vertx::close);
    }
}
