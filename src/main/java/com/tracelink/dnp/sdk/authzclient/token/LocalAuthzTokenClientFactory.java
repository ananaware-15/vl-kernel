package com.tracelink.dnp.sdk.authzclient.token;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import io.jsonwebtoken.Jwts;
import io.jsonwebtoken.SignatureAlgorithm;
import io.jsonwebtoken.security.Keys;
import org.apache.commons.lang3.RandomStringUtils;
import org.joda.time.DateTime;

import java.security.KeyPair;
import java.security.PrivateKey;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static com.tracelink.dnp.utils.DnpUtils.uuid;

/**
 * The local authz client factory.
 */
class LocalAuthzTokenClientFactory {

    /**
     * Returns an instance of TLAuthzTokenClient configured for local development.
     * @param logger - The dnp context logger.
     * @return - TLAuthzTokenClient
     */
    public TLAuthzTokenClient getInstance(ContextLogger logger) {
        SignatureAlgorithm signatureAlgorithm = SignatureAlgorithm.RS256;

        // TODO: Generating a new KeyPair per a request is slow.
        //  Use localConfig and generate local key file only as needed.
        KeyPair keys = generateKeyPair(signatureAlgorithm);

        return new TLAuthzTokenClient(
                () -> keys.getPublic(),
                generateToken(keys.getPrivate(), signatureAlgorithm),
                logger
        );
    }

    private KeyPair generateKeyPair(SignatureAlgorithm signatureAlgorithm) {
        return Keys.keyPairFor(signatureAlgorithm);
    }

    private String generateToken(PrivateKey privateKey, SignatureAlgorithm signatureAlgorithm) {
        // TODO: Generate JWT claims based on localConfig overrides
        Map devCompany = getRandomCompany();
        Map user = getUser();

        return Jwts.builder()
                .setExpiration(DateTime.now().plusHours(1).toDate())
                .setIssuedAt(DateTime.now().toDate())
                .signWith(privateKey, signatureAlgorithm)
                .claim(TLAuthzTokenClient.USER, user)
                .claim(TLAuthzTokenClient.COMPANIES, List.of(devCompany))
                .compact();
    }

    private Map getRandomCompany() {
        String companyId = System.getProperty("companyId", uuid());

        return Map.of(TLAuthzTokenClient.NETWORK_NODE_ID, companyId,
                TLAuthzTokenClient.COMPANY_ID, uuid(),
                TLAuthzTokenClient.COMPANY_NAME, RandomStringUtils.randomAlphabetic(10),
                TLAuthzTokenClient.COMPANY_ACTIVE, true);
    }

    private HashMap getUser() {
        String userId = System.getProperty("userId", uuid());
        String userEmail = System.getProperty("userEmail", "test@tracelink.com");

        HashMap user = new HashMap();
        user.put(TLAuthzTokenClient.USER_ID, userId);
        user.put(TLAuthzTokenClient.USER_EMAIL, userEmail);
        return user;
    }
}
