package com.tracelink.dnp.sdk.authzclient;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.pojos.authorization.tokenv3.Roles;
import com.tracelink.dnp.sdk.authzclient.token.LocalAuthzTokenClientFactory;
import com.tracelink.dnp.sdk.smclient.rx.SMClientRxFactory;
import com.tracelink.dnp.sdk.utils.PropertiesUtils;
import com.tracelink.dnp.sm.VaultAdminClient;
import com.tracelink.dnp.sm.VaultClient;
import com.tracelink.dnp.sm.VaultClientBase;
import com.tracelink.dnp.utils.ExponentialRetryRx;
import com.tracelink.dnp.utils.functional.Try;
import io.jsonwebtoken.JwtParser;
import io.jsonwebtoken.Jwts;
import io.jsonwebtoken.jackson.io.JacksonDeserializer;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.lang3.StringEscapeUtils;
import org.apache.commons.lang3.StringUtils;
import org.bouncycastle.asn1.x509.SubjectPublicKeyInfo;
import org.bouncycastle.openssl.PEMParser;
import org.bouncycastle.openssl.jcajce.JcaPEMKeyConverter;

import java.io.StringReader;
import java.security.PublicKey;
import java.util.Map;

public class VaultKeyLoaderImpl implements VaultKeyLoader {

    private static final String AUTH_SM_PUBLIC_KEY_PATH = "/keys";
    private static final String AUTH_SM_PUBLIC_KEY_NAME = "authzPublicKey";
    private final VaultClientBase secretClient;
    private final ContextLogger logger;
    private PublicKey publicKey;
    private JwtParser tokenParser;
    //TODO remove when all tokens from queued messages will be in the v3 format
    private JwtParser tokenParserV2;

    /**
     * Constructor for rx context.
     *
     * @param vertx   - vertx instance
     * @param context - DNP RX context
     */
    public VaultKeyLoaderImpl(Vertx vertx, DnpContextRx context) {
        this.logger = context.log();
        String app = context.headers().event().appName();
        logger.info("Creating VaultKeyLoader with EventClientRx, app: {}", app);
        if (SMClientRxFactory.isAdminApp(app)) {
            secretClient = new VaultAdminClient(vertx,
                    context.transport().events(),
                    context.configuration(),
                    logger,
                    context.metric());
        } else {
            secretClient = new VaultClient(vertx,
                    context.transport().events(),
                    context.configuration(),
                    logger,
                    context.metric());
        }

        if (PropertiesUtils.isLocal()) {
            this.saveKeyAndCreateTokenParser(LocalAuthzTokenClientFactory.KEYS_AND_SIGNATURE.getLeft().getPublic());
        }
    }

    /**
     * FOR TESTING ONLY
     *
     * @param client the mocked vault client
     * @param logger a logger
     */
    public VaultKeyLoaderImpl(VaultClientBase client, ContextLogger logger) {
        this.logger = logger;
        this.secretClient = client;
    }

    /**
     * Loader initialization, must be called before any other
     *
     * @return Public key
     */
    public Single<PublicKey> initialize() {
        return secretClient.initialize()
                .toSingleDefault("")
                .flatMap(ign -> loadSecretFromVault());
    }

    /**
     * Load public key from vault.
     *
     * @return The newly loaded public key
     */
    private Single<PublicKey> loadSecretFromVault() {
        ExponentialRetryRx retryRx = ExponentialRetryRx.builder()
                .withMaximumRetryCount(5)
                .withExponentialDelay(500, 2)
                .withMaximumDelayInMilliseconds(5000)
                .build();

        return secretClient.getGlobalSecret(AUTH_SM_PUBLIC_KEY_PATH, AUTH_SM_PUBLIC_KEY_NAME)
                .retryWhen(retryRx)
                .doOnError(err -> logger.error("decodeSecretKey: failed to load public key from vault", err))
                .flatMap(this::decodeSecretKey)
                .doOnSuccess(this::saveKeyAndCreateTokenParser);
    }

    //making this method protected for easier mocking
    protected Single<PublicKey> decodeSecretKey(String pemKey) {
        return Try.success(pemKey)
                .filter(StringUtils::isNotEmpty)
                .peek(key -> logger.info("decodeSecretKey: secret key length: {}", key.length()))
                .map(key -> StringEscapeUtils.unescapeJava(key.trim()))
                .flatMapTry(key -> {
                    try (PEMParser pemParser = new PEMParser(new StringReader(key))) {
                        SubjectPublicKeyInfo subjectPublicKeyInfo = (SubjectPublicKeyInfo) pemParser.readObject();
                        JcaPEMKeyConverter converter = new JcaPEMKeyConverter();
                        return Try.ofNullable(converter.getPublicKey(subjectPublicKeyInfo))
                                .onSuccess(pk -> logger.info("decodeSecretKey: successfully parsed public key"));
                    }
                })
                .onFailure(ex -> logger.error("decodeSecretKey: failed to decode public key", ex))
                .toSingle();
    }

    private void saveKeyAndCreateTokenParser(PublicKey key) {
        this.publicKey = key;
        this.tokenParser = Jwts.parserBuilder()
                .setSigningKey(key)
                .deserializeJsonWith(new JacksonDeserializer<>(Map.of(
                        "User",
                        com.tracelink.dnp.pojos.authorization.tokenv3.User.class,
                        "CompanyMemberships",
                        com.tracelink.dnp.pojos.authorization.tokenv3.CompanyMembership[].class,
                        "ApplicationMemberships",
                        com.tracelink.dnp.pojos.authorization.tokenv3.ApplicationMembership[].class,
                        "ProcessNetworkMemberships",
                        com.tracelink.dnp.pojos.authorization.tokenv3.ProcessNetworkMembership[].class,
                        "Roles",
                        Roles.class
                )))
                .build();
        //TODO remove when all tokens from queued messages will be in the v3 format
        this.tokenParserV2 = Jwts.parserBuilder()
                .setSigningKey(key)
                .deserializeJsonWith(new JacksonDeserializer<>(Map.of(
                        "User",
                        com.tracelink.dnp.pojos.authorization.tokenv2.User.class,
                        "CompanyMemberships",
                        com.tracelink.dnp.pojos.authorization.tokenv2.CompanyMembership[].class,
                        "ApplicationMemberships",
                        com.tracelink.dnp.pojos.authorization.tokenv2.ApplicationMembership[].class,
                        "ProcessNetworkMemberships",
                        com.tracelink.dnp.pojos.authorization.tokenv2.ProcessNetworkMembership[].class
                )))
                .build();
    }

    /**
     * Gets the token V2 parser .
     *
     * @return The JwtParser that already uses the loaded vault public key
     */
    //TODO remove when all tokens from queued messages will be in the v3 format
    public Single<JwtParser> getTokenParserV2() {
        return getTokenParser().map(ign -> this.tokenParserV2);
    }

    /**
     * Gets the token parser.
     *
     * @return The JwtParser that already uses the loaded vault public key
     */
    public Single<JwtParser> getTokenParser() {
        return Try.ofNullable(publicKey)
                .onFailure(ex -> logger.error("The public key for VaultKeyLoader is null. "
                        + "Usually this happens when the Vault is not available "))
                .flatMap(key -> Try.ofNullable(this.tokenParser))
                .onFailure(ex -> logger.error("The JwtParser for VaultKeyLoader is null. "
                        + "Usually this happens when the Vault is not available "))
                .toSingle();
    }

    /**
     * Reloads the token parser.
     *
     * @return The JwtParser with updated vault public key
     */
    public synchronized Single<JwtParser> reload() {
        return loadSecretFromVault()
                .flatMap(ign -> this.getTokenParser());
    }
}
