package com.tracelink.dnp.sdk.authzclient.token;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.pojos.authorizationmanager.refreshtokenresponsev1.AuthorizationManagerRefreshTokenResponseV1;
import com.tracelink.dnp.pojos.authorizationmanager.refreshtokenv1.AuthorizationManagerRefreshTokenV1;
import com.tracelink.dnp.pojos.headers.HeaderContextV2;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.transport.rx.EventClientRxImpl;
import com.tracelink.dnp.testutils.UnitTestUtils;
import io.reactivex.Single;
import io.reactivex.plugins.RxJavaPlugins;
import io.reactivex.schedulers.TestScheduler;
import org.junit.After;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.Mockito;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotSame;
import static org.junit.Assert.assertSame;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.powermock.api.mockito.PowerMockito.whenNew;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PrepareForTest({AuthzTokenRefresher.class, EventClientRxImpl.class})
public class AuthzTokenRefresherTest {

    @After
    public void afterEach() {
        RxJavaPlugins.reset();
    }

    @Test
    public void refreshTokenReturnsTokenFromTypedResponse() {
        EventClientRxImpl eventClient = mockEventClient("fresh-token");
        AuthzTokenRefresher refresher = new AuthzTokenRefresher(createBuilderFixture().originalBuilder);

        String refreshedToken = refresher
                .refreshToken("expired-token")
                .test().values().getFirst();

        assertEquals("fresh-token", refreshedToken);
        verify(eventClient, times(1)).send(
                eq(AuthzTokenRefresher.REFRESH_TOKEN_EVENT_NAME),
                eq(AuthzTokenRefresher.AUTHORIZATION_MANAGER_APP_NAME),
                argThat(request -> "expired-token".equals(((AuthorizationManagerRefreshTokenV1) request).getToken())),
                eq(AuthorizationManagerRefreshTokenResponseV1.class));
    }

    @Test
    public void refreshTokenRetriesThreeTimesBeforeSuccess() {
        TestScheduler scheduler = new TestScheduler();
        RxJavaPlugins.setIoSchedulerHandler(ignored -> scheduler);

        EventClientRxImpl eventClient = Mockito.mock(EventClientRxImpl.class);
        AtomicInteger attempts = new AtomicInteger();
        Mockito.when(eventClient.send(
                        eq(AuthzTokenRefresher.REFRESH_TOKEN_EVENT_NAME),
                        eq(AuthzTokenRefresher.AUTHORIZATION_MANAGER_APP_NAME),
                        any(AuthorizationManagerRefreshTokenV1.class),
                        eq(AuthorizationManagerRefreshTokenResponseV1.class)))
                .thenAnswer(invocation -> attempts.incrementAndGet() < 4
                        ? Single.error(new InternalServerErrorException("temporary failure"))
                        : Single.just(new AuthorizationManagerRefreshTokenResponseV1()
                        .withRefreshToken("fresh-token")));
        try {
            whenNew(EventClientRxImpl.class).withAnyArguments().thenReturn(eventClient);
        } catch (Exception e) {
            throw new RuntimeException("Failed to mock EventClientRxImpl constructor", e);
        }

        AuthzTokenRefresher refresher = new AuthzTokenRefresher(createBuilderFixture().originalBuilder);

        var observer = refresher
                .refreshToken("expired-token")
                .test();

        assertEquals(1, attempts.get());
        observer.assertNotComplete();

        scheduler.advanceTimeBy(1499, TimeUnit.MILLISECONDS);
        assertEquals(3, attempts.get());
        observer.assertNotComplete();

        scheduler.advanceTimeBy(1, TimeUnit.MILLISECONDS);
        observer.assertComplete();
        observer.assertValue("fresh-token");
        assertEquals(4, attempts.get());
        verify(eventClient, times(4)).send(
                eq(AuthzTokenRefresher.REFRESH_TOKEN_EVENT_NAME),
                eq(AuthzTokenRefresher.AUTHORIZATION_MANAGER_APP_NAME),
                argThat(request -> "expired-token".equals(((AuthorizationManagerRefreshTokenV1) request).getToken())),
                eq(AuthorizationManagerRefreshTokenResponseV1.class));
    }

    @Test
    public void cloneAndPrepareStackReturnsCloneWithRewrittenStartupStack() {
        BuilderFixture fixture = createBuilderFixture();
        Map<String, Object> originalStack = fixture.clonedHeader.getStack();

        DnpContextBuilder result = AuthzTokenRefresher.cloneAndPrepareStack(fixture.originalBuilder);

        assertSame(fixture.clonedBuilder, result);
        assertNotSame(originalStack, fixture.clonedHeader.getStack());
        String stackEntry = (String) fixture.clonedHeader.getStack().get("0");
        String[] stackParts = stackEntry.split("\\|");
        assertEquals(4, stackParts.length);
        assertEquals("forwarding", stackParts[1]);
        assertEquals("kernel", stackParts[2]);
        assertEquals("source-app:onStart:v1", stackParts[3]);

        //verify the logger
        verify(fixture.logger).createChildLogger(AuthzTokenRefresher.class.getName());
        verify(fixture.clonedBuilder).withLogger(fixture.childLogger);
        assertSame(fixture.childLogger, fixture.clonedBuilder.getLogger());
    }

    private static EventClientRxImpl mockEventClient(String refreshToken) {
        return mockEventClient(Single.just(new AuthorizationManagerRefreshTokenResponseV1().withRefreshToken(refreshToken)));
    }

    private static EventClientRxImpl mockEventClient(Single<AuthorizationManagerRefreshTokenResponseV1> refreshTokenResponse) {
        EventClientRxImpl eventClient = Mockito.mock(EventClientRxImpl.class);
        Mockito.when(eventClient.send(
                        eq(AuthzTokenRefresher.REFRESH_TOKEN_EVENT_NAME),
                        eq(AuthzTokenRefresher.AUTHORIZATION_MANAGER_APP_NAME),
                        any(AuthorizationManagerRefreshTokenV1.class),
                        eq(AuthorizationManagerRefreshTokenResponseV1.class)))
                .thenReturn(refreshTokenResponse);
        try {
            whenNew(EventClientRxImpl.class).withAnyArguments().thenReturn(eventClient);
        } catch (Exception e) {
            throw new RuntimeException("Failed to mock EventClientRxImpl constructor", e);
        }
        return eventClient;
    }

    static BuilderFixture createBuilderFixture() {
        ContextLogger logger = Mockito.spy(UnitTestUtils.createUnitTestLogger(TLAuthzTokenClient.class));
        ContextLogger childLogger = UnitTestUtils.createUnitTestLogger(AuthzTokenRefresher.class);
        DnpContextBuilder originalBuilder = Mockito.mock(DnpContextBuilder.class);
        Mockito.when(originalBuilder.getLogger()).thenReturn(logger);
        HeadersInternalRequestHeaderV2 originalHeader = new HeadersInternalRequestHeaderV2()
                .withContext(new HeaderContextV2())
                .withStack(new HashMap<>(Map.of("0", "stale|stack|entry|value")));
        Mockito.when(originalBuilder.getHeader()).thenReturn(originalHeader);

        ModuleContext moduleContext = ModuleContext.builder()
                .withAppName("source-app")
                .withModuleName("source-module")
                .build();

        DnpContextBuilder clonedBuilder = Mockito.mock(DnpContextBuilder.class);
        HeadersInternalRequestHeaderV2 clonedHeader = new HeadersInternalRequestHeaderV2()
                .withContext(new HeaderContextV2())
                .withStack(new HashMap<>(Map.of("0", "stale|stack|entry|value")));

        Mockito.when(originalBuilder.clone()).thenReturn(clonedBuilder);
        Mockito.when(clonedBuilder.getModuleContext()).thenReturn(moduleContext);
        Mockito.when(clonedBuilder.getHeader()).thenReturn(clonedHeader);
        Mockito.when(clonedBuilder.getLogger()).thenReturn(logger, childLogger);
        Mockito.when(logger.createChildLogger(AuthzTokenRefresher.class.getName())).thenReturn(childLogger);
        Mockito.when(clonedBuilder.withLogger(childLogger)).thenReturn(clonedBuilder);

        return new BuilderFixture(originalBuilder, clonedBuilder, logger, childLogger, clonedHeader);
    }

    static class BuilderFixture {
        final DnpContextBuilder originalBuilder;
        private final DnpContextBuilder clonedBuilder;
        private final ContextLogger logger;
        private final ContextLogger childLogger;
        private final HeadersInternalRequestHeaderV2 clonedHeader;

        private BuilderFixture(DnpContextBuilder originalBuilder,
                               DnpContextBuilder clonedBuilder,
                               ContextLogger logger,
                               ContextLogger childLogger,
                               HeadersInternalRequestHeaderV2 clonedHeader) {
            this.originalBuilder = originalBuilder;
            this.clonedBuilder = clonedBuilder;
            this.logger = logger;
            this.childLogger = childLogger;
            this.clonedHeader = clonedHeader;
        }
    }
}
