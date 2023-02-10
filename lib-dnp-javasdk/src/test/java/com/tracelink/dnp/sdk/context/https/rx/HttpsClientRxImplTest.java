package com.tracelink.dnp.sdk.context.https.rx;

import com.tracelink.dnp.api.context.https.HttpResponseEntity;
import com.tracelink.dnp.api.context.https.rx.HttpsClientRx;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.vertx.reactivex.core.http.HttpClient;
import junit.framework.TestCase;
import org.hamcrest.Matchers;
import org.junit.Assert;
import org.mockito.Mockito;

import java.util.concurrent.TimeUnit;

public class HttpsClientRxImplTest extends TestCase {

    private ModuleContext mockedModuleContext;
    private ContextLogger mockedContextLogger;
    private HttpClient mockedHttpClient;

    private void mockPost() {
        mockedModuleContext = Mockito.mock(ModuleContext.class);
        mockedContextLogger = Mockito.mock(ContextLogger.class);
        mockedHttpClient = Mockito.mock(HttpClient.class);
    }

    public void testPost() throws InterruptedException {
        mockedModuleContext = Mockito.mock(ModuleContext.class);
        mockedContextLogger = Mockito.mock(ContextLogger.class);
        JsonObject data = new JsonObject().put("testData", "data");
        HttpsClientRx httpsClientRx = new HttpsClientRxImpl(mockedModuleContext, mockedContextLogger);
        httpsClientRx.post("tracelink.com", "browse", data)
                .doOnSuccess(res -> {
                    Assert.assertThat(res.getStatusCode(), Matchers.is(200));
                    HttpResponseEntity entity = res.getEntity();
                    Assert.assertThat(entity.getContentLength(), Matchers.is(1));
                })
                .test()
                .assertNoErrors()
                .await(5000, TimeUnit.MILLISECONDS);
    }

    public void testPostWithHeaders() {

    }
}