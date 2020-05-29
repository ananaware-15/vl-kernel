package com.tracelink.dnp.sdk.authzclient.token;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.authzclient.VaultKeyLoader;
import com.tracelink.dnp.sdk.authzclient.vault.PublicKeyFactory;
import com.tracelink.dnp.sdk.exceptions.InternalException;
import com.tracelink.dnp.sdk.exceptions.UnauthorizedException;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonArray;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.jsonwebtoken.Claims;
import io.jsonwebtoken.ExpiredJwtException;
import io.jsonwebtoken.JwtException;
import io.jsonwebtoken.Jwts;
import io.vertx.core.json.Json;
import org.apache.commons.lang3.StringUtils;

import java.security.PublicKey;

/**
 * The Authorization Token Client.
 */
public class TLAuthzTokenClient {
    static final String NETWORK_NODE_ID = "rootNetworkNodeId";
    static final String COMPANIES = "Companies";
    static final String COMPANY_ID = "id";
    static final String COMPANY_NAME = "name";
    static final String COMPANY_ACTIVE = "active";
    static final String USER = "User";
    static final String USER_ID = "id";
    static final String USER_EMAIL = "email";

    private ContextLogger defaultLogger;
    private String userId;
    private String userEmail;
    private String networkNodeId;

    public JsonObject getAuthzClaims() {
        return authzClaims;
    }

    private JsonObject authzClaims;

    /**
     * Initializes the Authorization Token Client.
     * @param publicKeyFactory - The public key factory.
     * @param jwtAuthzToken - The raw Json Web Token.
     * @param logger - The context logger.
     */
    public TLAuthzTokenClient(PublicKeyFactory publicKeyFactory, String jwtAuthzToken, ContextLogger logger) {
        this.defaultLogger = logger;
        this.authzClaims = validateAndDecodeToken(publicKeyFactory, jwtAuthzToken);
    }

    /**
     * Returns the Network Node Id from the AuthZ Token claims.
     * @return the Network Node Id.
     */
    public String getNetworkNodeId() {
        return networkNodeId;
    }

    /**
     * The User Id from the AuthZ Token claims.
     * @return The user identifier.
     */
    public String getUserId() {
        return userId;
    }

    /**
     * The User Email from the AuthZ Token claims.
     * @return The user's email address.
     */
    public String getUserEmail() {
        return userEmail;
    }

    private JsonObject validateAndDecodeToken(PublicKeyFactory publicKeyFactory, String jwtAuthzToken) {
        // NOTE: Required to handle cases where we do not have a AuthZ token.
        // OPA will attempt to use this empty Json Object and should reject any user activity.
        if (StringUtils.isEmpty(jwtAuthzToken) || jwtAuthzToken.equalsIgnoreCase("Authz")) {
            return new JsonObject();
        }

        PublicKey publicKey = publicKeyFactory.getPublicKey();

        io.vertx.core.json.JsonObject token =  Try.ofNullable(publicKey)
                .mapTry(x -> Jwts.parser().setSigningKey(publicKey).parseClaimsJws(jwtAuthzToken).getBody())
                .mapException(this::mapDecodeExceptions)
                .mapTry(io.vertx.core.json.JsonObject::mapFrom)
                .get();

        JsonObject authzToken = JsonObject.fromJson(token.toString()).get();

        // NOTE: USER claim is optional
        if (authzToken.containsKey(USER)) {
            JsonObject user = authzToken.getJsonObject(USER);

            // NOTE: USER_ID claim is optional
            userId = user.containsKey(USER_ID) ? user.getString(USER_ID) : StringUtils.EMPTY;

            // NOTE: USER_EMAIL claim is optional
            userEmail = user.containsKey(USER_EMAIL) ? user.getString(USER_EMAIL) : StringUtils.EMPTY;

            // NOTE: A User may not be associated with any COMPANIES. The claim is optional
            if (authzToken.containsKey(COMPANIES)) {
                JsonArray companiesInfo = authzToken.getJsonArray(COMPANIES);

                // NOTE: A user should never be associated with more than one company.
                if (companiesInfo != null && companiesInfo.size() > 1) {
                    defaultLogger.error("Authz Token contains more than one company information. User id: "
                            + authzToken.getJsonObject(USER).getString(USER_ID));
                    throw new InternalException("Authz Token contains more than one company information");
                }

                // NOTE: If a user has no companies, it does not have a networkNodeId
                if (companiesInfo == null || companiesInfo.size() == 0) {
                    networkNodeId = StringUtils.EMPTY;
                } else {
                    networkNodeId = companiesInfo.getJsonObject(0).containsKey(NETWORK_NODE_ID)
                            ? companiesInfo.getJsonObject(0).getString(NETWORK_NODE_ID)
                            : StringUtils.EMPTY;
                }
            }
        }

        return authzToken;
    }

    private Throwable mapDecodeExceptions(Throwable throwable) {
        if (throwable instanceof ExpiredJwtException) {
            defaultLogger.error("Token Expired", throwable);
            return new UnauthorizedException("Authorization token expired");
        } else if (throwable instanceof JwtException || throwable instanceof ClassCastException) {
            defaultLogger.error("Failed to parse the token: ", throwable);
            return new UnauthorizedException("Invalid Authz Token in request");
        } else {
            return throwable;
        }
    }

}
