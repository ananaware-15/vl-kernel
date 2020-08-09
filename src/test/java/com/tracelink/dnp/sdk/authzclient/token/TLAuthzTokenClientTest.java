package com.tracelink.dnp.sdk.authzclient.token;

import com.google.common.collect.Maps;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.exceptions.AccessDeniedException;
import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.sdk.authzclient.VaultKeyLoader;
import com.tracelink.dnp.sdk.authzclient.vault.PublicKeyFactory;
import com.tracelink.dnp.sdk.exceptions.InternalKeyMismatchException;
import com.tracelink.dnp.utils.functional.Try;
import io.jsonwebtoken.Claims;
import io.jsonwebtoken.Jws;
import io.jsonwebtoken.JwtParser;
import io.jsonwebtoken.Jwts;
import io.jsonwebtoken.SignatureAlgorithm;
import io.jsonwebtoken.impl.DefaultClaims;
import io.jsonwebtoken.security.Keys;
import io.jsonwebtoken.security.SignatureException;
import io.reactivex.Single;
import org.apache.commons.lang3.RandomStringUtils;
import org.apache.commons.lang3.StringUtils;
import org.joda.time.DateTime;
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

import java.security.Key;
import java.security.KeyPair;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.junit.Assert.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.powermock.api.mockito.PowerMockito.mock;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
@PrepareForTest({Jwts.class})
public class TLAuthzTokenClientTest {

    @Mock
    private ContextLogger logger;

    private KeyPair defaultKeyPair;
    private PublicKeyFactory defaultKeyFactory;

    @Before
    public void beforeEach() {
        logger = mock(ContextLogger.class);

        defaultKeyPair = Keys.keyPairFor(SignatureAlgorithm.RS256);
        defaultKeyFactory = (vaultKeyLoader -> Single.just(defaultKeyPair.getPublic()));
    }

    @Test
    public void testInitializeSuccessFull() {
        Map<String, Object> user = generateUser();
        Map<String, Object> company = generateCompany();
        VaultKeyLoader vaultKeyLoader = mock(VaultKeyLoader.class);

        String jwt = Jwts.builder()
                .setExpiration(DateTime.now().plusHours(1).toDate())
                .setIssuedAt(DateTime.now().toDate())
                .signWith(defaultKeyPair.getPrivate(), SignatureAlgorithm.RS256)
                .claim(TLAuthzTokenClient.USER, user)
                .claim(TLAuthzTokenClient.COMPANIES, List.of(company))
                .compact();

        TLAuthzTokenClient tknClient = new TLAuthzTokenClient(defaultKeyFactory, defaultKeyFactory,
                    vaultKeyLoader, logger);
        Single<TLAuthzTokenClient> clientTry = tknClient.initialize(jwt);

        clientTry
                    .doOnSuccess(client -> {
                        assertThat(client.getUserId(), is(user.get(TLAuthzTokenClient.USER_ID)));
                        assertThat(client.getUserEmail(), is(user.get(TLAuthzTokenClient.USER_EMAIL)));
                        assertThat(client.getNetworkNodeId(), is(company.get(TLAuthzTokenClient.NETWORK_NODE_ID)));
                    })
                    .test()
                    .assertNoErrors()
                    .awaitDone(10, TimeUnit.SECONDS);
    }

    @Test
    public void testInitializeSuccessEmptyToken() {
        VaultKeyLoader vaultKeyLoader = mock(VaultKeyLoader.class);
                TLAuthzTokenClient tknClient = new TLAuthzTokenClient(defaultKeyFactory, defaultKeyFactory,
                    vaultKeyLoader, logger);
        Single<TLAuthzTokenClient> clientTry = tknClient.initialize(StringUtils.EMPTY);

        clientTry
                    .doOnSuccess(client -> {
                        assertThat(client.getUserId(), is(StringUtils.EMPTY));
                        assertThat(client.getUserEmail(), is(StringUtils.EMPTY));
                        assertThat(client.getNetworkNodeId(), is(StringUtils.EMPTY));
                    })
                    .test()
                    .assertNoErrors()
                    .awaitDone(10, TimeUnit.SECONDS);
    }

    @Test
    public void testInitializeSuccessUserInfoOnly() {
        Map<String, Object> user = generateUser();
        VaultKeyLoader vaultKeyLoader = mock(VaultKeyLoader.class);
        String jwt = Jwts.builder()
                .setExpiration(DateTime.now().plusHours(1).toDate())
                .setIssuedAt(DateTime.now().toDate())
                .signWith(defaultKeyPair.getPrivate(), SignatureAlgorithm.RS256)
                .claim(TLAuthzTokenClient.USER, user)
                .compact();

        TLAuthzTokenClient tknClient = new TLAuthzTokenClient(defaultKeyFactory, defaultKeyFactory,
            vaultKeyLoader, logger);
        Single<TLAuthzTokenClient> clientTry = tknClient.initialize(jwt);

        clientTry
                    .doOnSuccess(client -> {
                        assertThat(client.getUserId(), is(user.get(TLAuthzTokenClient.USER_ID)));
                        assertThat(client.getUserEmail(), is(user.get(TLAuthzTokenClient.USER_EMAIL)));
                        assertThat(client.getNetworkNodeId(), is(StringUtils.EMPTY));
                    })
                    .test()
                    .assertNoErrors()
                    .awaitDone(10, TimeUnit.SECONDS);
    }

    @Test
    public void testInitializeSuccessUserIdOnly() {
        Map<String, Object> user = generateUser();
        user.remove(TLAuthzTokenClient.USER_EMAIL);
        VaultKeyLoader vaultKeyLoader = mock(VaultKeyLoader.class);

        String jwt = Jwts.builder()
                .setExpiration(DateTime.now().plusHours(1).toDate())
                .setIssuedAt(DateTime.now().toDate())
                .signWith(defaultKeyPair.getPrivate(), SignatureAlgorithm.RS256)
                .claim(TLAuthzTokenClient.USER, user)
                .compact();

        TLAuthzTokenClient tknClient = new TLAuthzTokenClient(defaultKeyFactory, defaultKeyFactory,
            vaultKeyLoader, logger);
        Single<TLAuthzTokenClient> clientTry = tknClient.initialize(jwt);

        clientTry
                    .doOnSuccess(client -> {
                        assertThat(client.getUserId(), is(user.get(TLAuthzTokenClient.USER_ID)));
                        assertThat(client.getUserEmail(), is(StringUtils.EMPTY));
                        assertThat(client.getNetworkNodeId(), is(StringUtils.EMPTY));
                    })
                    .test()
                    .assertNoErrors()
                    .awaitDone(10, TimeUnit.SECONDS);

    }

    @Test
    public void testInitializeSuccessUserEmailOnly() {
        Map<String, Object> user = generateUser();
        user.remove(TLAuthzTokenClient.USER_ID);
        VaultKeyLoader vaultKeyLoader = mock(VaultKeyLoader.class);

        String jwt = Jwts.builder()
                .setExpiration(DateTime.now().plusHours(1).toDate())
                .setIssuedAt(DateTime.now().toDate())
                .signWith(defaultKeyPair.getPrivate(), SignatureAlgorithm.RS256)
                .claim(TLAuthzTokenClient.USER, user)
                .compact();

        TLAuthzTokenClient tknClient = new TLAuthzTokenClient(defaultKeyFactory, defaultKeyFactory,
            vaultKeyLoader, logger);
        Single<TLAuthzTokenClient> clientTry = tknClient.initialize(jwt);

        clientTry
                    .doOnSuccess(client -> {
                        assertThat(client.getUserId(), is(StringUtils.EMPTY));
                        assertThat(client.getUserEmail(), is(user.get(TLAuthzTokenClient.USER_EMAIL)));
                        assertThat(client.getNetworkNodeId(), is(StringUtils.EMPTY));
                    })
                    .test()
                    .assertNoErrors()
                    .awaitDone(10, TimeUnit.SECONDS);
    }

    @Test
    public void testInitializeFailMissingPublicKey() {
        VaultKeyLoader vaultKeyLoader = mock(VaultKeyLoader.class);
        TLAuthzTokenClient client = new TLAuthzTokenClient(
                vault -> Single.error(new IllegalArgumentException("Expected")),
                defaultKeyFactory,
                vaultKeyLoader,
                logger);

        Single<TLAuthzTokenClient> clientTry = client.initialize("token");
        clientTry
                    .doOnError(err -> {
                        assertThat(err, is(instanceOf(IllegalArgumentException.class)));
                    })
                    .test()
                    .assertError(IllegalArgumentException.class)
                    .awaitDone(10, TimeUnit.SECONDS);
    }

    @Test
    public void testInitializeFailInvalidToken() {
        VaultKeyLoader vaultKeyLoader = mock(VaultKeyLoader.class);
        Single<TLAuthzTokenClient> clientTry =
                    new TLAuthzTokenClient(defaultKeyFactory, defaultKeyFactory, vaultKeyLoader, logger)
                                .initialize("I'm an evil hacker. In a tea pot!");

        clientTry
                    .doOnError(err -> {
                        assertThat(err, is(instanceOf(AccessDeniedException.class)));
                    })
                    .test()
                    .assertError(AccessDeniedException.class)
                    .awaitDone(10, TimeUnit.SECONDS);
    }

    @Test
    public void testInitializeFailExpiredToken() {
        VaultKeyLoader vaultKeyLoader = mock(VaultKeyLoader.class);
        String jwt = Jwts.builder()
                .setExpiration(DateTime.now().minusHours(1).toDate())
                .setIssuedAt(DateTime.now().minusHours(2).toDate())
                .signWith(defaultKeyPair.getPrivate(), SignatureAlgorithm.RS256)
                .compact();

        Single<TLAuthzTokenClient> clientTry = new TLAuthzTokenClient(defaultKeyFactory, defaultKeyFactory,
                    vaultKeyLoader, logger)
                .initialize(jwt);

        clientTry
                    .doOnError(err -> {
                        assertThat(err, is(instanceOf(AccessDeniedException.class)));
                    })
                    .test()
                    .assertError(AccessDeniedException.class)
                    .awaitDone(10, TimeUnit.SECONDS);
    }

    @Test
    public void testInitializeFailTooManyCompanies() {
        VaultKeyLoader vaultKeyLoader = mock(VaultKeyLoader.class);
        String jwt = Jwts.builder()
                .setExpiration(DateTime.now().plusHours(1).toDate())
                .setIssuedAt(DateTime.now().toDate())
                .signWith(defaultKeyPair.getPrivate(), SignatureAlgorithm.RS256)
                .claim(TLAuthzTokenClient.USER, generateUser())
                .claim(TLAuthzTokenClient.COMPANIES, List.of(generateCompany(), generateCompany()))
                .compact();

        Single<TLAuthzTokenClient> clientTry = new TLAuthzTokenClient(defaultKeyFactory, defaultKeyFactory,
                    vaultKeyLoader, logger)
                .initialize(jwt);

        clientTry
                    .doOnError(err -> {
                        assertThat(err, is(instanceOf(InternalServerErrorException.class)));
                    })
                    .test()
                    .assertError(InternalServerErrorException.class)
                    .awaitDone(10, TimeUnit.SECONDS);
    }

    @Test
    public void testInitializeSuccessFailSignatureOnce() {
        VaultKeyLoader vaultKeyLoader = mock(VaultKeyLoader.class);
        Map<String, Object> user = generateUser();
        Map<String, Object> company = generateCompany();

        Jws<Claims> jwsClaims = setupJwtMocking();
        Claims claims = new DefaultClaims(Map.of(
                "exp", 1591198212,
                "iat", 1591194612,
                TLAuthzTokenClient.USER, user,
                TLAuthzTokenClient.COMPANIES, List.of(company)));
        PowerMockito.when(jwsClaims.getBody()).thenThrow(new SignatureException("Expected")).thenReturn(claims);

        Single<TLAuthzTokenClient> clientTry = new TLAuthzTokenClient(defaultKeyFactory, defaultKeyFactory,
                    vaultKeyLoader, logger)
                .initialize("token");

        clientTry
                    .doOnSuccess(client -> {
                        assertThat(client.getUserId(), is(user.get(TLAuthzTokenClient.USER_ID)));
                        assertThat(client.getUserEmail(), is(user.get(TLAuthzTokenClient.USER_EMAIL)));
                        assertThat(client.getNetworkNodeId(), is(company.get(TLAuthzTokenClient.NETWORK_NODE_ID)));
                    })
                    .test()
                    .assertNoErrors()
                    .awaitDone(10, TimeUnit.SECONDS);
    }

    @Test
    public void testInitializeFailSignatureTwice() {
        VaultKeyLoader vaultKeyLoader = mock(VaultKeyLoader.class);
        Jws<Claims> jwsClaims = setupJwtMocking();
        PowerMockito.when(jwsClaims.getBody()).thenThrow(new SignatureException("Expected")).thenThrow(new SignatureException("Expected"));

        Single<TLAuthzTokenClient> clientTry = new TLAuthzTokenClient(defaultKeyFactory, defaultKeyFactory,
                    vaultKeyLoader, logger)
                .initialize("token");

        clientTry
                    .doOnError(err -> {
                        assertThat(err, is(instanceOf(InternalKeyMismatchException.class)));
                    })
                    .test()
                    .assertError(InternalKeyMismatchException.class)
                    .awaitDone(10, TimeUnit.SECONDS);

    }

    private Map<String, Object> generateCompany() {
        return Map.of(TLAuthzTokenClient.NETWORK_NODE_ID, uuid(),
                TLAuthzTokenClient.COMPANY_ID, uuid(),
                TLAuthzTokenClient.COMPANY_NAME, RandomStringUtils.randomAlphabetic(10),
                TLAuthzTokenClient.COMPANY_ACTIVE, true);
    }

    private Map<String, Object> generateUser() {
        Map<String, Object> user = Maps.newHashMap();
        user.put(TLAuthzTokenClient.USER_ID, uuid());
        user.put(TLAuthzTokenClient.USER_EMAIL, "test@tracelink.com");
        return user;
    }

    @SuppressWarnings("unchecked")
    private Jws<Claims> setupJwtMocking() {
        JwtParser jwtParser = mock(JwtParser.class);
        PowerMockito.when(jwtParser.setSigningKey(any(Key.class))).thenReturn(jwtParser);

        PowerMockito.mockStatic(Jwts.class);
        PowerMockito.when(Jwts.parser()).thenReturn(jwtParser);

        Jws<Claims> jwsClaims = mock(Jws.class);
        PowerMockito.when(jwtParser.parseClaimsJws(anyString())).thenReturn(jwsClaims);

        return jwsClaims;
    }
}
