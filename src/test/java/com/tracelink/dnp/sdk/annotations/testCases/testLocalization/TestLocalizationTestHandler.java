package com.tracelink.dnp.sdk.annotations.testCases.testLocalization;

import com.tracelink.dnp.api.TLEventHandler;
import com.tracelink.dnp.api.context.Context;
import com.tracelink.dnp.sdk.annotations.testCases.schema.HelloResponseSchema;
import com.tracelink.dnp.sdk.annotations.testCases.schema.HelloSchema;
@com.tracelink.dnp.api.annotation.TLHandler(
        input = "app1:testSchemaTestEventHandler2:v1",
        output = "app1:testSchema-responseTestEventHandler2:v1",
        disableTranslation = true
)
public class TestLocalizationTestHandler extends TLEventHandler<HelloSchema, HelloResponseSchema> {
    public HelloResponseSchema processEvent(Context context, HelloSchema inputMessage) {
        final HelloResponseSchema helloResponseSchema = new HelloResponseSchema();
        helloResponseSchema.setMessage("Hello: " + inputMessage.getMessage() );
        return helloResponseSchema;
    }
}
