package com.tracelink.dnp.sdk.authzclient.opa;

import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.sdk.utils.EnvironmentUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.ext.web.client.HttpRequest;
import io.vertx.reactivex.ext.web.client.HttpResponse;
import io.vertx.reactivex.ext.web.client.WebClient;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.Mock;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import static org.hamcrest.Matchers.is;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThat;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.powermock.api.mockito.PowerMockito.mockStatic;
import static org.powermock.api.mockito.PowerMockito.when;

@SuppressWarnings("unchecked")
@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
@PrepareForTest({WebClient.class, EnvironmentUtils.class})
public class TLOpaClientImplTest {

    @Mock
    private Vertx vertx;

    @Mock
    private WebClient httpClient;

    @Before
    public void beforeEach() {
        vertx = PowerMockito.mock(Vertx.class);
        httpClient = PowerMockito.mock(WebClient.class);

        PowerMockito.mockStatic(WebClient.class);
        when(WebClient.create(any())).thenReturn(httpClient);
    }

    @Test
    public void testSendSuccess() {
        String responseBody = new JsonObject().put("data", "foo").toString();

        HttpResponse<String> response = PowerMockito.mock(HttpResponse.class);
        when(response.statusCode()).thenReturn(200);
        when(response.body()).thenReturn(responseBody);

        HttpRequest<String> request = PowerMockito.mock(HttpRequest.class);
        when(request.rxSendBuffer(any())).thenReturn(Single.just(response));

        TLOpaClientImpl client = new TLOpaClientImpl(vertx);
        client.send(request, "any")
                .doOnSuccess(resp -> assertThat(resp.toString(), is(responseBody)))
                .test()
                .assertNoErrors();
    }

    @Test
    public void testSendFailure() {
        HttpResponse<String> response = PowerMockito.mock(HttpResponse.class);
        when(response.statusCode()).thenReturn(500);
        when(response.statusMessage()).thenReturn("Expected");

        HttpRequest<String> request = PowerMockito.mock(HttpRequest.class);
        when(request.rxSendBuffer(any())).thenReturn(Single.just(response));

        TLOpaClientImpl client = new TLOpaClientImpl(vertx);
        client.send(request, "any")
                .test()
                .assertError(InternalServerErrorException.class)
                .assertError(ex -> ex.getMessage().equals("Invalid response from OPA server [500] : [Expected]"));
    }

    @Test
    public void testBuildFullOpaPolicyPath() {
        var policyName = "testPolicy";
        //expect failure when the deployment name cannot be found
        var tryResult = Try.ofNullable(policyName)
                .map(TLOpaClientImpl::buildFullOpaPolicyPath);
        assertTrue(tryResult.isFailure());

        //setting the deployment name
        var deploymentName = "dep-123";
        mockStatic(EnvironmentUtils.class);
        when(EnvironmentUtils.getDeploymentName()).thenReturn(deploymentName);
        var finalPolicyName = TLOpaClientImpl.buildFullOpaPolicyPath(policyName);
        assertEquals("/v1/policies/" + deploymentName + ".tar.gz/" + policyName + ".rego", finalPolicyName);
    }
}
