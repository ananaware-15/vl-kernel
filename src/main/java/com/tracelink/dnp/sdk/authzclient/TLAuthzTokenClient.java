package com.tracelink.dnp.sdk.authzclient;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.authzclient.vault.PublicKeyFactory;
import com.tracelink.dnp.sdk.exceptions.InternalException;
import com.tracelink.dnp.sdk.exceptions.UnauthorizedException;
import io.jsonwebtoken.Claims;
import io.jsonwebtoken.ExpiredJwtException;
import io.jsonwebtoken.JwtException;
import io.jsonwebtoken.Jwts;
import io.vertx.core.json.JsonArray;
import io.vertx.core.json.JsonObject;

import java.security.PublicKey;

/**
 * The Authorization Token Client.
 */
public class TLAuthzTokenClient {
    // TODO: Find out the claim name for NETWORK_NODE_ID.
    static final String NETWORK_NODE_ID = "rootNetworkNodeId";
    static final String COMPANIES = "Companies";
    static final String USER = "User";
    static final String USER_ID = "id";
    private ContextLogger defaultLogger;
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
        JsonArray companiesInfo = this.authzClaims.getJsonArray(COMPANIES);
        if (companiesInfo == null || companiesInfo.size() == 0) {
            return "";
        } else {
            return companiesInfo.getJsonObject(0).getString(NETWORK_NODE_ID);
        }
    }

    private JsonObject validateAndDecodeToken(PublicKeyFactory publicKeyFactory, String jwtAuthzToken) {
        // TODO: What is the purpose of passing in a string of Authz?
        // This by-passes JWT authentication validation...
        if (jwtAuthzToken.equalsIgnoreCase("Authz")) {
            return new JsonObject();
        }

        PublicKey publicKey = publicKeyFactory.get();

        Claims claims = Jwts.claims();
        try {
            claims = Jwts.parser().setSigningKey(publicKey).parseClaimsJws(jwtAuthzToken).getBody();
        } catch (ExpiredJwtException e) {
            defaultLogger.error(
                    "Authz Token Expired: Issued at " + claims.getIssuedAt() + "with expiry time "
                            + claims.getExpiration(), e);
            throw new UnauthorizedException("Authz Token Issue");
        } catch (JwtException | ClassCastException e) {
            defaultLogger.error("Authz Token Parse Failure: ", e);
            throw new UnauthorizedException("Authz Token Issue");
        }

        JsonObject authzToken = JsonObject.mapFrom(claims);
        JsonArray companiesInfo = authzToken.getJsonArray(COMPANIES);
        if (companiesInfo == null || companiesInfo.size() <= 1) {
            return authzToken;
        } else {
            defaultLogger.error("Authz Token contains more than one company information. User id: "
                    + authzToken.getJsonObject(USER).getString(USER_ID));
            throw new InternalException("Authz Token contains more than one company information");
        }
    }
}
