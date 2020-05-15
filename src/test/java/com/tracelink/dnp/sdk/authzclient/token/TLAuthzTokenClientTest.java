package com.tracelink.dnp.sdk.authzclient.token;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.exceptions.InternalException;
import com.tracelink.dnp.sdk.exceptions.UnauthorizedException;
import io.jsonwebtoken.Jwts;
import io.jsonwebtoken.SignatureAlgorithm;
import io.jsonwebtoken.security.Keys;
import org.apache.commons.lang3.RandomStringUtils;
import org.apache.commons.lang3.StringUtils;
import org.joda.time.DateTime;
import org.junit.Test;
import org.powermock.api.mockito.PowerMockito;

import java.security.KeyPair;
import java.security.PublicKey;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertEquals;

public class TLAuthzTokenClientTest {
    @Test(expected = IllegalArgumentException.class)
    public void InitializeTLAuthzTokenClient_MissingPublicKey() {
        ContextLogger logger  = PowerMockito.mock(ContextLogger.class);
        String jwt = "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJzdWIiOiIxMjM0NTY3ODkwIiwibmFtZSI6IkpvaG4gRG9lIiwiaWF0IjoxNTE2MjM5MDIyfQ.SflKxwRJSMeKKF2QT4fwpMeJf36POk6yJV_adQssw5c";

        TLAuthzTokenClient client = new TLAuthzTokenClient(
                () -> { throw new IllegalArgumentException("Public key not found"); }, jwt, logger);
        assertNull(client);
    }

    @Test
    public void Token_Is_Null() {
        ContextLogger logger  = PowerMockito.mock(ContextLogger.class);
        String jwt = null;
        PublicKey key = PowerMockito.mock(PublicKey.class);
        TLAuthzTokenClient client = new TLAuthzTokenClient(() -> key, jwt, logger);
        assertNotNull(client);
        assertEquals(StringUtils.EMPTY, client.getNetworkNodeId());
    }

    @Test
    public void Token_Is_Empty() {
        ContextLogger logger  = PowerMockito.mock(ContextLogger.class);
        String jwt = StringUtils.EMPTY;
        PublicKey key = PowerMockito.mock(PublicKey.class);
        TLAuthzTokenClient client = new TLAuthzTokenClient(() -> key, jwt, logger);
        assertNotNull(client);
        assertEquals(StringUtils.EMPTY, client.getNetworkNodeId());
    }

    @Test(expected = UnauthorizedException.class)
    public void Token_Malformed() {
        ContextLogger logger  = PowerMockito.mock(ContextLogger.class);
        String jwt = "I'm an evil hacker. In a tea pot.!";
        PublicKey key = PowerMockito.mock(PublicKey.class);
        TLAuthzTokenClient client = new TLAuthzTokenClient(() -> key, jwt, logger);
        assertNull(client);
    }

    @Test(expected = UnauthorizedException.class)
    public void Token_Expired() {
        ContextLogger logger  = PowerMockito.mock(ContextLogger.class);
        KeyPair keyPair = Keys.keyPairFor(SignatureAlgorithm.RS256);

        String jwt = Jwts.builder()
                .setExpiration(DateTime.now().minusHours(1).toDate())
                .setIssuedAt(DateTime.now().minusHours(2).toDate())
                .signWith(keyPair.getPrivate(), SignatureAlgorithm.RS256)
                .compact();

        TLAuthzTokenClient client = new TLAuthzTokenClient(() -> keyPair.getPublic(), jwt, logger);
        assertNull(client);
    }

    @Test(expected = InternalException.class)
    public void Token_Contains_More_Than_One_Company() {
        ContextLogger logger  = PowerMockito.mock(ContextLogger.class);
        KeyPair keyPair = Keys.keyPairFor(SignatureAlgorithm.RS256);

        String jwt = Jwts.builder()
                .setExpiration(DateTime.now().plusHours(1).toDate())
                .setIssuedAt(DateTime.now().toDate())
                .signWith(keyPair.getPrivate(), SignatureAlgorithm.RS256)
                .claim(TLAuthzTokenClient.USER, getUser())
                .claim(TLAuthzTokenClient.COMPANIES, List.of(getRandomCompany(), getRandomCompany()))
                .compact();

        TLAuthzTokenClient client = new TLAuthzTokenClient(() -> keyPair.getPublic(), jwt, logger);
        assertNull(client);
    }

    @Test(expected = InternalException.class)
    public void Token_Missing_User_Claim() {
        ContextLogger logger  = PowerMockito.mock(ContextLogger.class);
        KeyPair keyPair = Keys.keyPairFor(SignatureAlgorithm.RS256);

        String jwt = Jwts.builder()
                .setExpiration(DateTime.now().plusHours(1).toDate())
                .setIssuedAt(DateTime.now().toDate())
                .signWith(keyPair.getPrivate(), SignatureAlgorithm.RS256)
                .claim(TLAuthzTokenClient.COMPANIES, List.of(getRandomCompany()))
                .compact();

        TLAuthzTokenClient client = new TLAuthzTokenClient(() -> keyPair.getPublic(), jwt, logger);
        assertNull(client);
    }

    @Test(expected = InternalException.class)
    public void Token_Missing_User_Id_Claim() {
        HashMap user = getUser();
        // Removing the user id
        user.remove(TLAuthzTokenClient.USER_ID);
        ContextLogger logger  = PowerMockito.mock(ContextLogger.class);
        KeyPair keyPair = Keys.keyPairFor(SignatureAlgorithm.RS256);

        String jwt = Jwts.builder()
                .setExpiration(DateTime.now().plusHours(1).toDate())
                .setIssuedAt(DateTime.now().toDate())
                .signWith(keyPair.getPrivate(), SignatureAlgorithm.RS256)
                .claim(TLAuthzTokenClient.USER, user)
                .claim(TLAuthzTokenClient.COMPANIES, List.of(getRandomCompany()))
                .compact();

        TLAuthzTokenClient client = new TLAuthzTokenClient(() -> keyPair.getPublic(), jwt, logger);
        assertNull(client);
    }

    @Test(expected = InternalException.class)
    public void Token_Missing_User_Email_Claim() {
        HashMap user = getUser();
        // Removing the user email
        user.remove(TLAuthzTokenClient.USER_EMAIL);
        ContextLogger logger  = PowerMockito.mock(ContextLogger.class);
        KeyPair keyPair = Keys.keyPairFor(SignatureAlgorithm.RS256);

        String jwt = Jwts.builder()
                .setExpiration(DateTime.now().plusHours(1).toDate())
                .setIssuedAt(DateTime.now().toDate())
                .signWith(keyPair.getPrivate(), SignatureAlgorithm.RS256)
                .claim(TLAuthzTokenClient.USER, user)
                .claim(TLAuthzTokenClient.COMPANIES, List.of(getRandomCompany()))
                .compact();

        TLAuthzTokenClient client = new TLAuthzTokenClient(() -> keyPair.getPublic(), jwt, logger);
        assertNull(client);
    }

    @Test
    public void Token_getNetworkNodeId_MissingClaim() {
        ContextLogger logger  = PowerMockito.mock(ContextLogger.class);
        KeyPair keyPair = Keys.keyPairFor(SignatureAlgorithm.RS256);

        String jwt = Jwts.builder()
                .setExpiration(DateTime.now().plusHours(1).toDate())
                .setIssuedAt(DateTime.now().toDate())
                .signWith(keyPair.getPrivate(), SignatureAlgorithm.RS256)
                .claim(TLAuthzTokenClient.USER, getUser())
                .compact();

        TLAuthzTokenClient client = new TLAuthzTokenClient(() -> keyPair.getPublic(), jwt, logger);
        assertEquals("NetworkNodeId should be empty", StringUtils.EMPTY, client.getNetworkNodeId());
    }

    @Test
    public void Token_getUserId_ValidClaim() {
        Map user = getUser();
        String expectedUserId = user.get(TLAuthzTokenClient.USER_ID).toString();
        Map randomCompany = getRandomCompany();
        ContextLogger logger  = PowerMockito.mock(ContextLogger.class);
        KeyPair keyPair = Keys.keyPairFor(SignatureAlgorithm.RS256);

        String jwt = Jwts.builder()
                .setExpiration(DateTime.now().plusHours(1).toDate())
                .setIssuedAt(DateTime.now().toDate())
                .signWith(keyPair.getPrivate(), SignatureAlgorithm.RS256)
                .claim(TLAuthzTokenClient.USER, user)
                .claim(TLAuthzTokenClient.COMPANIES, List.of(randomCompany))
                .compact();

        TLAuthzTokenClient client = new TLAuthzTokenClient(() -> keyPair.getPublic(), jwt, logger);
        assertEquals("UserId should be", expectedUserId, client.getUserId());
    }

    @Test
    public void Token_getUserEmail_ValidClaim() {
        HashMap user = getUser();
        String expectedUserEmail = user.get(TLAuthzTokenClient.USER_EMAIL).toString();

        Map randomCompany = getRandomCompany();
        ContextLogger logger  = PowerMockito.mock(ContextLogger.class);
        KeyPair keyPair = Keys.keyPairFor(SignatureAlgorithm.RS256);

        String jwt = Jwts.builder()
                .setExpiration(DateTime.now().plusHours(1).toDate())
                .setIssuedAt(DateTime.now().toDate())
                .signWith(keyPair.getPrivate(), SignatureAlgorithm.RS256)
                .claim(TLAuthzTokenClient.USER, user)
                .claim(TLAuthzTokenClient.COMPANIES, List.of(randomCompany))
                .compact();

        TLAuthzTokenClient client = new TLAuthzTokenClient(() -> keyPair.getPublic(), jwt, logger);
        assertEquals("UserEmail should be", expectedUserEmail, client.getUserEmail());
    }

    @Test
    public void Token_getNetworkNodeId_ValidClaim() {
        Map randomCompany = getRandomCompany();
        String expectedNetworkNodeId = randomCompany.get(TLAuthzTokenClient.NETWORK_NODE_ID).toString();
        ContextLogger logger  = PowerMockito.mock(ContextLogger.class);
        KeyPair keyPair = Keys.keyPairFor(SignatureAlgorithm.RS256);

        String jwt = Jwts.builder()
                .setExpiration(DateTime.now().plusHours(1).toDate())
                .setIssuedAt(DateTime.now().toDate())
                .signWith(keyPair.getPrivate(), SignatureAlgorithm.RS256)
                .claim(TLAuthzTokenClient.USER, getUser())
                .claim(TLAuthzTokenClient.COMPANIES, List.of(randomCompany))
                .compact();

        TLAuthzTokenClient client = new TLAuthzTokenClient(() -> keyPair.getPublic(), jwt, logger);
        assertEquals("NetworkNodeId should be", expectedNetworkNodeId, client.getNetworkNodeId());
    }

    private Map getRandomCompany() {
        return Map.of(TLAuthzTokenClient.NETWORK_NODE_ID, uuid(),
                "id", uuid(),
                "name", RandomStringUtils.randomAlphabetic(10),
                "active", true);
    }

    private HashMap getUser() {
        HashMap user = new HashMap();
        user.put(TLAuthzTokenClient.USER_ID, uuid());
        user.put(TLAuthzTokenClient.USER_EMAIL, "test@tracelink.com");
        return user;
    }
}
