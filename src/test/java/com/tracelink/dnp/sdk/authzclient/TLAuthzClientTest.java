package com.tracelink.dnp.sdk.authzclient;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.exceptions.AccessDeniedException;
import com.tracelink.dnp.sdk.authzclient.opa.TLOpaClient;
import com.tracelink.dnp.sdk.authzclient.policy.TLPolicyClientImpl;
import com.tracelink.dnp.sdk.authzclient.policy.TLRxPolicyClientImpl;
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

import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.nullValue;
import static org.junit.Assert.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*", "sun.security.ssl" +
        ".*"})
@PrepareForTest({TLAuthzClient.class, TLOpaClient.class,
        TLPolicyClientImpl.class, TLRxPolicyClientImpl.class,
        VaultKeyLoader.class, Jwts.class})
public class TLAuthzClientTest {

    @Mock
    private Vertx vertx;

    @Mock
    private ContextLogger logger;

    @Mock
    private VaultKeyLoader vaultKeyLoader;

    @Mock
    private Jws<Claims> jwsClaims;

    @SuppressWarnings("unchecked")
    @Before
    public void beforeEach() throws Exception {
        vertx = PowerMockito.mock(Vertx.class);
        logger = PowerMockito.mock(ContextLogger.class);

        TLOpaClient tlOpaClient = PowerMockito.mock(TLOpaClient.class);
        PowerMockito.whenNew(TLOpaClient.class).withAnyArguments().thenReturn(tlOpaClient);

        TLPolicyClientImpl policyClient = PowerMockito.mock(TLPolicyClientImpl.class);
        PowerMockito.whenNew(TLPolicyClientImpl.class).withAnyArguments().thenReturn(policyClient);

        TLRxPolicyClientImpl rxPolicyClient = PowerMockito.mock(TLRxPolicyClientImpl.class);
        PowerMockito.whenNew(TLRxPolicyClientImpl.class).withAnyArguments().thenReturn(rxPolicyClient);

        vaultKeyLoader = PowerMockito.mock(VaultKeyLoader.class);
        KeyPair keyPair = Keys.keyPairFor(SignatureAlgorithm.RS256);
        PowerMockito.when(vaultKeyLoader.getPublicKey()).thenReturn(keyPair.getPublic());
        PowerMockito.when(vaultKeyLoader.loadSecretFromVault()).thenReturn(Single.just(keyPair.getPublic()));

        PowerMockito.mockStatic(VaultKeyLoader.class);
        PowerMockito.when(VaultKeyLoader.getInstance()).thenReturn(vaultKeyLoader);

        JwtParser jwtParser = PowerMockito.mock(JwtParser.class);
        PowerMockito.when(jwtParser.setSigningKey(any(Key.class))).thenReturn(jwtParser);

        PowerMockito.mockStatic(Jwts.class);
        PowerMockito.when(Jwts.parser()).thenReturn(jwtParser);

        jwsClaims = PowerMockito.mock(Jws.class);
        PowerMockito.when(jwtParser.parseClaimsJws(anyString())).thenReturn(jwsClaims);
    }

    @Test
    public void testInitializeSuccess() {
        Claims claims = new DefaultClaims(Map.of("exp", 1591198212, "iat", 1591194612));
        PowerMockito.when(jwsClaims.getBody()).thenReturn(claims);

        Try<TLAuthzClient> authzClientTry = new TLAuthzClient(vertx, logger)
                .initialize("token", "src");

        assertThat(authzClientTry.isSuccess(), is(true));

        TLAuthzClient authzClient = authzClientTry.get();
        assertThat(authzClient.policyClient(), is(not(nullValue())));
        assertThat(authzClient.rxPolicyClient(), is(not(nullValue())));
    }

    @Test
    public void testInitializeFailExpired() {
        PowerMockito.when(jwsClaims.getBody()).thenThrow(new ExpiredJwtException(null, null, "Expected"));

        Try<TLAuthzClient> authzClientTry = new TLAuthzClient(vertx, logger)
                .initialize("token", "src");

        assertThat(authzClientTry.isSuccess(), is(false));
        assertThat(authzClientTry.getCause(), is(instanceOf(AccessDeniedException.class)));
    }

    @Test
    public void testInitializeFailSignatureOnce() {
        Claims claims = new DefaultClaims(Map.of("exp", 1591198212, "iat", 1591194612));
        PowerMockito.when(jwsClaims.getBody()).thenThrow(new SignatureException("Expected")).thenReturn(claims);

        Try<TLAuthzClient> authzClientTry = new TLAuthzClient(vertx, logger)
                .initialize("token", "src");

        assertThat(authzClientTry.isSuccess(), is(true));

        TLAuthzClient authzClient = authzClientTry.get();
        assertThat(authzClient.policyClient(), is(not(nullValue())));
        assertThat(authzClient.rxPolicyClient(), is(not(nullValue())));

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

        Try<TLAuthzClient> authzClientTry = new TLAuthzClient(vertx, logger)
                .initialize("token", "src");

        assertThat(authzClientTry.isSuccess(), is(false));
        assertThat(authzClientTry.getCause(), is(instanceOf(InternalKeyMismatchException.class)));
    }
}
