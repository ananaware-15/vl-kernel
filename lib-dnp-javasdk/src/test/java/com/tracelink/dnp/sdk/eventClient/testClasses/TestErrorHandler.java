package com.tracelink.dnp.sdk.eventClient.testClasses;

import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.api.handlers.events.rx.DnpEventHandlerRx;
import com.tracelink.dnp.sdk.annotations.testCases.schema.HelloResponseSchema;
import com.tracelink.dnp.sdk.annotations.testCases.schema.HelloSchema;
import com.tracelink.dnp.sdk.utils.TestUtils;
import io.reactivex.Single;

import java.util.concurrent.TimeoutException;

@com.tracelink.dnp.api.annotation.TLHandler(
        input = "demo:error-request:v1",
        output = "demo:hello-response:v1"
)
public class TestErrorHandler extends DnpEventHandlerRx<HelloSchema, HelloResponseSchema> {

    @Override
    public Single<HelloResponseSchema> processEvent(DnpContextRx dnpContextRx, HelloSchema helloSchema) {
        return Single.fromCallable(() -> {
            String message = helloSchema.getMessage();
            if (message.startsWith("InternalServerErrorException:")) {
                dnpContextRx.log().info("Command throw exception: " + message);
                throw new InternalServerErrorException(message);
            } else if (message.startsWith("TimeoutException:")) {
                dnpContextRx.log().info("Command throw exception: " + message);
                throw new TimeoutException(message);
            } else if (message.startsWith("Slow:")) {
                String[] parts = message.split(":");
                dnpContextRx.log().info("Command slow: " + parts[1]);
                TestUtils.sleep(Long.parseLong(parts[1]));
            }

            return new HelloResponseSchema().withMessage("Response: " + message);
        });
    }
}
