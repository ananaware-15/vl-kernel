package com.tracelink.dnp.sdk.authzclient.token;

import com.google.common.collect.Maps;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.exceptions.AccessDeniedException;
import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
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

import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.junit.Assert.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;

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
        logger = PowerMockito.mock(ContextLogger.class);

        defaultKeyPair = Keys.keyPairFor(SignatureAlgorithm.RS256);
        defaultKeyFactory = (() -> Try.success(defaultKeyPair.getPublic()));
    }

    @Test
    public void testInitializeSuccessFull() {
        Map<String, Object> user = generateUser();
        Map<String, Object> company = generateCompany();

        String jwt = Jwts.builder()
                .setExpiration(DateTime.now().plusHours(1).toDate())
                .setIssuedAt(DateTime.now().toDate())
                .signWith(defaultKeyPair.getPrivate(), SignatureAlgorithm.RS256)
                .claim(TLAuthzTokenClient.USER, user)
                .claim(TLAuthzTokenClient.COMPANIES, List.of(company))
                .compact();

        TLAuthzTokenClient client = new TLAuthzTokenClient(defaultKeyFactory, defaultKeyFactory, logger);
        Try<TLAuthzTokenClient> clientTry = client.initialize(jwt);
        assertThat(clientTry.isSuccess(), is(true));
        assertThat(clientTry.get(), is(client));
        assertThat(client.getUserId(), is(user.get(TLAuthzTokenClient.USER_ID)));
        assertThat(client.getUserEmail(), is(user.get(TLAuthzTokenClient.USER_EMAIL)));
        assertThat(client.getNetworkNodeId(), is(company.get(TLAuthzTokenClient.NETWORK_NODE_ID)));
    }

    @Test
    public void testInitializeSuccessEmptyToken() {
        TLAuthzTokenClient client = new TLAuthzTokenClient(defaultKeyFactory, defaultKeyFactory, logger);
        Try<TLAuthzTokenClient> clientTry = client.initialize(StringUtils.EMPTY);
        assertThat(clientTry.isSuccess(), is(true));
        assertThat(clientTry.get(), is(client));
        assertThat(client.getUserId(), is(StringUtils.EMPTY));
        assertThat(client.getUserEmail(), is(StringUtils.EMPTY));
        assertThat(client.getNetworkNodeId(), is(StringUtils.EMPTY));
    }

    @Test
    public void testInitializeSuccessUserInfoOnly() {
        Map<String, Object> user = generateUser();

        String jwt = Jwts.builder()
                .setExpiration(DateTime.now().plusHours(1).toDate())
                .setIssuedAt(DateTime.now().toDate())
                .signWith(defaultKeyPair.getPrivate(), SignatureAlgorithm.RS256)
                .claim(TLAuthzTokenClient.USER, user)
                .compact();

        TLAuthzTokenClient client = new TLAuthzTokenClient(defaultKeyFactory, defaultKeyFactory, logger);
        Try<TLAuthzTokenClient> clientTry = client.initialize(jwt);
        assertThat(clientTry.isSuccess(), is(true));
        assertThat(clientTry.get(), is(client));
        assertThat(client.getUserId(), is(user.get(TLAuthzTokenClient.USER_ID)));
        assertThat(client.getUserEmail(), is(user.get(TLAuthzTokenClient.USER_EMAIL)));
        assertThat(client.getNetworkNodeId(), is(StringUtils.EMPTY));
    }

    @Test
    public void testInitializeSuccessUserIdOnly() {
        Map<String, Object> user = generateUser();
        user.remove(TLAuthzTokenClient.USER_EMAIL);

        String jwt = Jwts.builder()
                .setExpiration(DateTime.now().plusHours(1).toDate())
                .setIssuedAt(DateTime.now().toDate())
                .signWith(defaultKeyPair.getPrivate(), SignatureAlgorithm.RS256)
                .claim(TLAuthzTokenClient.USER, user)
                .compact();

        TLAuthzTokenClient client = new TLAuthzTokenClient(defaultKeyFactory, defaultKeyFactory, logger);
        Try<TLAuthzTokenClient> clientTry = client.initialize(jwt);
        assertThat(clientTry.isSuccess(), is(true));
        assertThat(clientTry.get(), is(client));
        assertThat(client.getUserId(), is(user.get(TLAuthzTokenClient.USER_ID)));
        assertThat(client.getUserEmail(), is(StringUtils.EMPTY));
        assertThat(client.getNetworkNodeId(), is(StringUtils.EMPTY));
    }

    @Test
    public void testInitializeSuccessUserEmailOnly() {
        Map<String, Object> user = generateUser();
        user.remove(TLAuthzTokenClient.USER_ID);

        String jwt = Jwts.builder()
                .setExpiration(DateTime.now().plusHours(1).toDate())
                .setIssuedAt(DateTime.now().toDate())
                .signWith(defaultKeyPair.getPrivate(), SignatureAlgorithm.RS256)
                .claim(TLAuthzTokenClient.USER, user)
                .compact();

        TLAuthzTokenClient client = new TLAuthzTokenClient(defaultKeyFactory, defaultKeyFactory, logger);
        Try<TLAuthzTokenClient> clientTry = client.initialize(jwt);
        assertThat(clientTry.isSuccess(), is(true));
        assertThat(clientTry.get(), is(client));
        assertThat(client.getUserId(), is(StringUtils.EMPTY));
        assertThat(client.getUserEmail(), is(user.get(TLAuthzTokenClient.USER_EMAIL)));
        assertThat(client.getNetworkNodeId(), is(StringUtils.EMPTY));
    }

    @Test
    public void testInitializeFailMissingPublicKey() {
        TLAuthzTokenClient client = new TLAuthzTokenClient(
                () -> Try.failure(new IllegalArgumentException("Expected")),
                defaultKeyFactory,
                logger);

        Try<TLAuthzTokenClient> clientTry = client.initialize("token");
        assertThat(clientTry.isSuccess(), is(false));
        assertThat(clientTry.getCause(), is(instanceOf(IllegalArgumentException.class)));
    }

    @Test
    public void testInitializeFailInvalidToken() {
        Try<TLAuthzTokenClient> clientTry = new TLAuthzTokenClient(defaultKeyFactory, defaultKeyFactory, logger)
                .initialize("I'm an evil hacker. In a tea pot!");

        assertThat(clientTry.isSuccess(), is(false));
        assertThat(clientTry.getCause(), is(instanceOf(AccessDeniedException.class)));
    }

    @Test
    public void testInitializeFailExpiredToken() {
        String jwt = Jwts.builder()
                .setExpiration(DateTime.now().minusHours(1).toDate())
                .setIssuedAt(DateTime.now().minusHours(2).toDate())
                .signWith(defaultKeyPair.getPrivate(), SignatureAlgorithm.RS256)
                .compact();

        Try<TLAuthzTokenClient> clientTry = new TLAuthzTokenClient(defaultKeyFactory, defaultKeyFactory, logger)
                .initialize(jwt);

        assertThat(clientTry.isSuccess(), is(false));
        assertThat(clientTry.getCause(), is(instanceOf(AccessDeniedException.class)));
    }

    @Test
    public void testInitializeFailTooManyCompanies() {
        String jwt = Jwts.builder()
                .setExpiration(DateTime.now().plusHours(1).toDate())
                .setIssuedAt(DateTime.now().toDate())
                .signWith(defaultKeyPair.getPrivate(), SignatureAlgorithm.RS256)
                .claim(TLAuthzTokenClient.USER, generateUser())
                .claim(TLAuthzTokenClient.COMPANIES, List.of(generateCompany(), generateCompany()))
                .compact();

        Try<TLAuthzTokenClient> clientTry = new TLAuthzTokenClient(defaultKeyFactory, defaultKeyFactory, logger)
                .initialize(jwt);

        assertThat(clientTry.isSuccess(), is(false));
        assertThat(clientTry.getCause(), is(instanceOf(InternalServerErrorException.class)));
    }

    @Test
    public void testInitializeSuccessFailSignatureOnce() {
        Map<String, Object> user = generateUser();
        Map<String, Object> company = generateCompany();

        Jws<Claims> jwsClaims = setupJwtMocking();
        Claims claims = new DefaultClaims(Map.of(
                "exp", 1591198212,
                "iat", 1591194612,
                TLAuthzTokenClient.USER, user,
                TLAuthzTokenClient.COMPANIES, List.of(company)));
        PowerMockito.when(jwsClaims.getBody()).thenThrow(new SignatureException("Expected")).thenReturn(claims);

        Try<TLAuthzTokenClient> clientTry = new TLAuthzTokenClient(defaultKeyFactory, defaultKeyFactory, logger)
                .initialize("token");

        assertThat(clientTry.isSuccess(), is(true));

        TLAuthzTokenClient client = clientTry.get();
        assertThat(client.getUserId(), is(user.get(TLAuthzTokenClient.USER_ID)));
        assertThat(client.getUserEmail(), is(user.get(TLAuthzTokenClient.USER_EMAIL)));
        assertThat(client.getNetworkNodeId(), is(company.get(TLAuthzTokenClient.NETWORK_NODE_ID)));
    }

    @Test
    public void testInitializeFailSignatureTwice() {
        Jws<Claims> jwsClaims = setupJwtMocking();
        PowerMockito.when(jwsClaims.getBody()).thenThrow(new SignatureException("Expected")).thenThrow(new SignatureException("Expected"));

        Try<TLAuthzTokenClient> clientTry = new TLAuthzTokenClient(defaultKeyFactory, defaultKeyFactory, logger)
                .initialize("token");

        assertThat(clientTry.isSuccess(), is(false));
        assertThat(clientTry.getCause(), is(instanceOf(InternalKeyMismatchException.class)));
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
        JwtParser jwtParser = PowerMockito.mock(JwtParser.class);
        PowerMockito.when(jwtParser.setSigningKey(any(Key.class))).thenReturn(jwtParser);

        PowerMockito.mockStatic(Jwts.class);
        PowerMockito.when(Jwts.parser()).thenReturn(jwtParser);

        Jws<Claims> jwsClaims = PowerMockito.mock(Jws.class);
        PowerMockito.when(jwtParser.parseClaimsJws(anyString())).thenReturn(jwsClaims);

        return jwsClaims;
    }
}
