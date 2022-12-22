package com.tracelink.dnp.sdk.eventClient.testClasses;

import com.tracelink.dnp.adminutils.mpf.MessageClientRegistry;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.handlers.events.rx.DnpEventHandlerRx;
import com.tracelink.dnp.sdk.annotations.testCases.schema.HelloResponseSchema;
import com.tracelink.dnp.sdk.annotations.testCases.schema.HelloSchema;
import io.reactivex.Completable;
import io.reactivex.Single;

@com.tracelink.dnp.api.annotation.TLHandler(
        input = "demo:hello-request:v1",
        output = "demo:hello-response:v1"
)
public class TestEventHandler extends DnpEventHandlerRx<HelloSchema, HelloResponseSchema> {

    @Override
    public Completable preRegister(DnpContextRx context) {
        return Completable.fromAction(() -> context.log().info("In Preregister"));
    }

    @Override
    public Single<HelloResponseSchema> processEvent(DnpContextRx context, HelloSchema hello) {
        return MessageClientRegistry.getProvider().getClient()
                .map(client -> {
                    var stack = context.headers().event().stack();
                    String msg = String.format("Hello: %s; MPF Version: %s; Stack[0]: %s",
                            hello.getMessage(),
                            client.getMpfVersion(),
                            stack.size() > 0 ? stack.get(0).toString() : "[NA]");
                    return new HelloResponseSchema().withMessage(msg);
                });
    }

    @Override
    public Completable preDestroy(DnpContextRx context) {
        return Completable.fromAction(() -> context.log().info("In Predestroy"));
    }
}
