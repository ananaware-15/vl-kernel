package com.tracelink.dnp.sdk.authzclient;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.exceptions.AccessDeniedException;
import com.tracelink.dnp.pojos.headers.HeaderContextV2;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.authzclient.policy.TLPolicyClientImpl;
import com.tracelink.dnp.sdk.authzclient.policy.TLRxPolicyClientImpl;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenClient;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.solution.SolutionClientImpl;
import com.tracelink.dnp.sdk.exceptions.InternalKeyMismatchException;
import com.tracelink.dnp.utils.functional.Try;
import io.jsonwebtoken.Claims;
import io.jsonwebtoken.ExpiredJwtException;
import io.jsonwebtoken.Jws;
import io.jsonwebtoken.JwtParser;
import io.jsonwebtoken.Jwts;
import io.jsonwebtoken.SignatureAlgorithm;
import io.jsonwebtoken.impl.DefaultClaims;
import io.jsonwebtoken.security.Keys;
import io.jsonwebtoken.security.SignatureException;
import io.reactivex.Maybe;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.Mockito;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.security.Key;
import java.security.KeyPair;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.nullValue;
import static org.junit.Assert.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.powermock.api.mockito.PowerMockito.mock;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
@PrepareForTest({TLAuthzClient.class,
        TLPolicyClientImpl.class, TLRxPolicyClientImpl.class,
        VaultKeyLoader.class, Jwts.class})
public class TLAuthzClientTest {

    @Mock
    private ContextLogger logger;

    @Mock
    private VaultKeyLoader vaultKeyLoader;

    @Mock
    private Jws<Claims> jwsClaims;

    private DnpContextBuilder ctxBuilder;

    @SuppressWarnings("unchecked")
    @Before
    public void beforeEach() throws Exception {
        logger = PowerMockito.mock(ContextLogger.class);

        TLPolicyClientImpl policyClient = PowerMockito.mock(TLPolicyClientImpl.class);
        PowerMockito.whenNew(TLPolicyClientImpl.class).withAnyArguments().thenReturn(policyClient);

        TLRxPolicyClientImpl rxPolicyClient = PowerMockito.mock(TLRxPolicyClientImpl.class);
        PowerMockito.whenNew(TLRxPolicyClientImpl.class).withAnyArguments().thenReturn(rxPolicyClient);

        vaultKeyLoader = PowerMockito.mock(VaultKeyLoader.class);
        KeyPair keyPair = Keys.keyPairFor(SignatureAlgorithm.RS256);
        PowerMockito.when(vaultKeyLoader.getPublicKey()).thenReturn(Try.success(keyPair.getPublic()));
        PowerMockito.when(vaultKeyLoader.loadSecretFromVault()).thenReturn(Single.just(keyPair.getPublic()));

        JwtParser jwtParser = PowerMockito.mock(JwtParser.class);
        PowerMockito.when(jwtParser.setSigningKey(any(Key.class))).thenReturn(jwtParser);

        PowerMockito.mockStatic(Jwts.class);
        PowerMockito.when(Jwts.parser()).thenReturn(jwtParser);

        jwsClaims = PowerMockito.mock(Jws.class);
        PowerMockito.when(jwtParser.parseClaimsJws(anyString())).thenReturn(jwsClaims);

        ctxBuilder = DnpContextBuilder.ofType(DnpContextBuilder.BuilderType.RX)
                .withHeader(new HeadersInternalRequestHeaderV2()
                        .withFromMethod("src")
                        .withContext(new HeaderContextV2().withAuthzToken("token")))
                .withVertx(Vertx.vertx())
                .withModuleContext(ModuleContext.builder().build())
                .withVaultKeyLoader(vaultKeyLoader)
                .withLogger(logger);
    }

    @Test
    public void testInitializeSuccess() {
        Claims claims = new DefaultClaims(Map.of("exp", 1591198212, "iat", 1591194612));
        PowerMockito.when(jwsClaims.getBody()).thenReturn(claims);

        Maybe<TLAuthzClient> authzClientTry =
                new TLAuthzClient(logger, ctxBuilder, mock(TLAuthzTokenClient.class), mock(SolutionClientImpl.class))
                        .initialize();

        authzClientTry
                .doOnSuccess(authzClient -> {
                    assertThat(authzClient.policyClient(), is(not(nullValue())));
                    assertThat(authzClient.rxPolicyClient(), is(not(nullValue())));
                })
                .test()
                .assertNoErrors()
                .awaitDone(10, TimeUnit.SECONDS);
    }

    @Test
    public void testInitializeFailExpired() {
        PowerMockito.when(jwsClaims.getBody()).thenThrow(new ExpiredJwtException(null, null, "Expected"));

        Maybe<TLAuthzClient> authzClientTry =
                new TLAuthzClient(logger, ctxBuilder, mock(TLAuthzTokenClient.class), mock(SolutionClientImpl.class))
                        .initialize();

        authzClientTry
                .doOnError(err -> {
                    assertThat(err, is(instanceOf(AccessDeniedException.class)));
                })
                .test()
                .assertError(AccessDeniedException.class)
                .awaitDone(10, TimeUnit.SECONDS);
    }

    @Test
    public void testInitializeSuccessFailSignatureOnce() {
        Claims claims = new DefaultClaims(Map.of("exp", 1591198212, "iat", 1591194612));
        PowerMockito.when(jwsClaims.getBody()).thenThrow(new SignatureException("Expected")).thenReturn(claims);

        Maybe<TLAuthzClient> authzClientTry =
                new TLAuthzClient(logger, ctxBuilder, mock(TLAuthzTokenClient.class), mock(SolutionClientImpl.class))
                        .initialize();

        authzClientTry
                .doOnSuccess(authzClient -> {
                    assertThat(authzClient.policyClient(), is(not(nullValue())));
                    assertThat(authzClient.rxPolicyClient(), is(not(nullValue())));
                })
                .test()
                .assertNoErrors()
                .awaitDone(10, TimeUnit.SECONDS);

        ArgumentCaptor<String> messageCaptor = ArgumentCaptor.forClass(String.class);
        ArgumentCaptor<Throwable> causeCaptor = ArgumentCaptor.forClass(Throwable.class);
        Mockito.verify(logger).error(messageCaptor.capture(), causeCaptor.capture());
        assertThat(messageCaptor.getAllValues().size(), is(1));
        assertThat(causeCaptor.getAllValues().size(), is(1));
        assertThat(causeCaptor.getValue(), is(instanceOf(InternalKeyMismatchException.class)));
    }

    @Test
    public void testInitializeFailSignatureTwice() {
        PowerMockito.when(jwsClaims.getBody()).thenThrow(new SignatureException("Expected")).thenThrow(new SignatureException("Expected"));

        Maybe<TLAuthzClient> authzClientTry =
                new TLAuthzClient(logger, ctxBuilder, mock(TLAuthzTokenClient.class), mock(SolutionClientImpl.class))
                        .initialize();

        authzClientTry
                .doOnError(err -> {
                    assertThat(err, is(instanceOf(InternalKeyMismatchException.class)));
                })
                .test()
                .assertError(InternalKeyMismatchException.class)
                .awaitDone(10, TimeUnit.SECONDS);
    }
}
