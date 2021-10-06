package com.tracelink.dnp.sdk.eventClient.testClasses;

import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.handlers.events.rx.DnpEventHandlerRx;
import com.tracelink.dnp.sdk.annotations.testCases.schema.HelloResponseSchema;
import com.tracelink.dnp.sdk.annotations.testCases.schema.HelloSchema;
import io.reactivex.Single;

@com.tracelink.dnp.api.annotation.TLHandler(
        input = "demo:npe-request:v1",
        output = "demo:hello-response:v1"
)
public class NPEEventHandler extends DnpEventHandlerRx<HelloSchema, HelloResponseSchema> {

    @Override
    public Single<HelloResponseSchema> processEvent(DnpContextRx dnpContextRx, HelloSchema hello) {
        return Single.fromCallable(() -> {
            if (1 == 1) {
                throw new NullPointerException("A null pointer exception.");
            }

            return new HelloResponseSchema().withMessage("Hello: " + hello.getMessage());
        });
    }
}
