package com.tracelink.dnp.sdk.authzclient.token;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.authzclient.VaultKeyLoader;
import com.tracelink.dnp.utils.functional.Try;
import io.jsonwebtoken.Jwts;
import io.jsonwebtoken.SignatureAlgorithm;
import io.jsonwebtoken.security.Keys;
import io.reactivex.Single;
import org.apache.commons.lang3.RandomStringUtils;
import org.joda.time.DateTime;

import java.security.KeyPair;
import java.security.PrivateKey;
import java.security.PublicKey;
import java.util.List;
import java.util.Map;

import static com.tracelink.dnp.utils.DnpUtils.uuid;

/**
 * The local authz client factory.
 */
class LocalAuthzTokenClientFactory implements AuthzTokenClientFactory {

    private final KeyPair keyPair;
    private final String generatedAuthToken;

    LocalAuthzTokenClientFactory() {
        SignatureAlgorithm signatureAlgorithm = SignatureAlgorithm.RS256;
        keyPair = Keys.keyPairFor(signatureAlgorithm);
        generatedAuthToken = generateToken(keyPair.getPrivate(), signatureAlgorithm);
    }

    /**
     * Returns an instance of TLAuthzTokenClient configured for local development.
     *
     * @param logger     - Context logger
     * @param authzToken - AuthZ token
     * @param vaultKeyLoader - The vaultKey loader
     * @return An initialized TLAuthzTokenClient instance
     */
    public Single<TLAuthzTokenClient> getInstance(ContextLogger logger, String authzToken,
                VaultKeyLoader vaultKeyLoader) {
        return new TLAuthzTokenClient(this::getCachedKeyFactory, this::getRefreshKeyFactory, vaultKeyLoader, logger)
                .initialize(generatedAuthToken);
    }

    private Single<PublicKey> getCachedKeyFactory(VaultKeyLoader vaultKeyLoader) {
        return Single.just(keyPair.getPublic());
    }

    private Single<PublicKey> getRefreshKeyFactory(VaultKeyLoader vaultKeyLoader) {
        return Single.just(keyPair.getPublic());
    }

    private String generateToken(PrivateKey privateKey, SignatureAlgorithm signatureAlgorithm) {
        // TODO: Generate JWT claims based on localConfig overrides
        return Jwts.builder()
                .setExpiration(DateTime.now().plusHours(1).toDate())
                .setIssuedAt(DateTime.now().toDate())
                .signWith(privateKey, signatureAlgorithm)
                .claim(TLAuthzTokenClient.USER, generateUser())
                .claim(TLAuthzTokenClient.COMPANIES, List.of(generateCompany()))
                .compact();
    }

    private Map<String, Object> generateCompany() {
        String companyId = System.getProperty("companyId", uuid());

        return Map.of(TLAuthzTokenClient.NETWORK_NODE_ID, companyId,
                TLAuthzTokenClient.COMPANY_ID, uuid(),
                TLAuthzTokenClient.COMPANY_NAME, RandomStringUtils.randomAlphabetic(10),
                TLAuthzTokenClient.COMPANY_ACTIVE, true);
    }

    private Map<String, Object> generateUser() {
        String userId = System.getProperty("userId", uuid());
        String userEmail = System.getProperty("userEmail", "test@tracelink.com");

        return Map.of(TLAuthzTokenClient.USER_ID, userId,
            TLAuthzTokenClient.USER_EMAIL, userEmail);
    }
}
