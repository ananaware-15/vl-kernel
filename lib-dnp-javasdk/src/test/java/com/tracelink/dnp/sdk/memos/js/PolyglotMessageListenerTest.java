package com.tracelink.dnp.sdk.memos.js;

import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.api.models.TLJsonObject;
import com.tracelink.dnp.polyglot.PolyglotContext;
import com.tracelink.dnp.refcount.ReferenceCountedEnvelope;
import com.tracelink.dnp.sdk.context.JsTestBase;
import com.tracelink.dnp.sdk.utils.ContextPoolHelper;
import org.graalvm.polyglot.Context;
import org.graalvm.polyglot.Value;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.is;

public class PolyglotMessageListenerTest extends JsTestBase {

    private Context graalContext;
    private ReferenceCountedEnvelope<? extends PolyglotContext> contextRef;
    private PolyglotMessageListener messageListener;
    private boolean doReleaseContextRef;

    @Before
    public void beforeEach() throws Exception {
        super.beforeEach();

        graalContext = Context.newBuilder("js").build();
        String source = "({ processMemo: function (context, memo) {\n"
                + "  context.log().warn('Received memo: ' + JSON.stringify(memo));\n"
                + "}})";
        Value listener = graalContext.eval("js", source);

        contextRef = ContextPoolHelper.borrowContext();
        doReleaseContextRef = true;

        messageListener = new PolyglotMessageListener(moduleContext, listener, contextRef,
                (ctx, moduleCtx, ref) -> dnpContextJs);
    }

    @After
    public void afterEach() {
        if (doReleaseContextRef) {
            contextRef.release();
            messageListener.close();
        }

        graalContext.close();
        super.afterEach();
    }

    @Test
    public void testProcessMemoActive() {
        TLJsonObject memo = new TLJsonObject().put("key", "value");
        messageListener.processMemo(dnpContext, memo)
                .test()
                .awaitCount(1)
                .assertNoErrors();

        ArgumentCaptor<String> warnMsg = ArgumentCaptor.forClass(String.class);
        Mockito.verify(contextLogger, Mockito.times(1)).warn(warnMsg.capture());
        assertThat(warnMsg.getValue(), is("Received memo: " + memo.toString()));
    }

    @Test
    public void testProcessMemoInactive() {
        contextRef.release();
        messageListener.close();
        doReleaseContextRef = false;

        TLJsonObject memo = new TLJsonObject().put("key", "value");
        messageListener.processMemo(dnpContext, memo)
                .test()
                .awaitCount(1)
                .assertError(BadRequestException.class);
    }
}
