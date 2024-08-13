package com.tracelink.dnp.sdk.context.secret.js;

import com.tracelink.dnp.api.context.secret.rx.SecretClientRx;
import com.tracelink.dnp.polyglot.PolyglotInterop;
import com.tracelink.dnp.polyglot.js.Promise;
import com.tracelink.dnp.polyglot.docs.annotations.JsClass;
import com.tracelink.dnp.polyglot.docs.annotations.JsFunction;
import com.tracelink.dnp.polyglot.docs.annotations.JsParameter;
import com.tracelink.dnp.polyglot.docs.annotations.JsReturnType;
import io.reactivex.Single;
import org.graalvm.polyglot.HostAccess;
import org.graalvm.polyglot.Value;

@JsClass(displayName = "SecretClient",
        description = "Allows access to application secrets stored in the Security Manager")
public class SecretClientJs {

    private final SecretClientRx delegate;
    private final PolyglotInterop jsJava;

    public SecretClientJs(SecretClientRx delegate, PolyglotInterop jsJava) {
        this.delegate = delegate;
        this.jsJava = jsJava;
    }

    /**
     * Get global common secret from Secret Manager.
     * If the secret doesn't exist in Secret Manager, an exception will be thrown.
     * If the app is not granted READ permission for the global secretPath, an exception will be thrown.
     * <p>
     * SecretPath: must starts with "/", e.g. "/keys" or "keys/aws"
     * Key: is only character allowed, e.g. "kongKey" or "s3"
     *
     * @param secretPath a secretPath used to specify a full secret path
     * @param key        a key used to get secret upon secret path
     * @return An observable that displays result of getGlobalSecret.
     */
    @JsFunction(description = "Get a global common secret from Secret Manager.",
            parameters = {
                    @JsParameter(type = String.class,
                            name = "secretPath",
                            description = "The path used to specify a full secret path"),
                    @JsParameter(type = String.class,
                            name = "key",
                            description = "The key used to get secret upon secret path")
            },
            returnType = @JsReturnType(type = Promise.class,
                    genericType = String.class,
                    description = "The global secret"
            ))
    @HostAccess.Export
    public Value getGlobalSecret(String secretPath, String key) {
        Single<String> result = delegate.getGlobalSecret(secretPath, key);
        return jsJava.toAsyncString(result);
    }

    /**
     * Get private secret from Secret Manager.
     * If the secret doesn't exist in Secret Manager, an exception will be thrown.
     * If the app is not granted READ permission for the secretPath, an exception will be thrown.
     * <p>
     * SecretPath: must starts with "/", e.g. "/keys" or "keys/aws"
     * Key: is only character allowed, e.g. "kongKey" or "s3"
     *
     * @param secretPath a secretPath used to specify a full secret path
     * @param key        a key used to get secret upon secret path
     * @return An observable that displays result of getSecret.
     */
    @JsFunction(description = "Get a private secret from Secret Manager.",
            parameters = {
                    @JsParameter(type = String.class,
                            name = "secretPath",
                            description = "The path used to specify a full secret path"),
                    @JsParameter(type = String.class,
                            name = "key",
                            description = "The key used to get secret upon secret path")
            },
            returnType = @JsReturnType(type = Promise.class,
                    genericType = String.class,
                    description = "The secret"
            ))
    @HostAccess.Export
    public Value getSecret(String secretPath, String key) {
        Single<String> result = delegate.getSecret(secretPath, key);
        return jsJava.toAsyncString(result);
    }

    /**
     * Create a private secret in Secret Manager.
     * If the secret already stored in Secret Manager, an update will be triggered.
     * If the app is not granted CREATE permission for the secretPath, an exception will be thrown.
     * <p>
     * SecretPath: must starts with "/", e.g. "/keys" or "keys/aws"
     * Key: is only character allowed, e.g. "kongKey" or "s3"
     * Val: is only String allowed, e.g. "kongKeyValue" or "cA&dBTdRjd84"
     *
     * @param secretPath a secretPath used to specify a full secret path
     * @param key        a key used to create secret upon secret path
     * @param val        a value paired with the secret key
     * @return An observable that displays result of createSecret.
     */
    @JsFunction(description = "Create a private secret in Secret Manager.",
            parameters = {
                    @JsParameter(type = String.class,
                            name = "secretPath",
                            description = "The path used to specify a full secret path"),
                    @JsParameter(type = String.class,
                            name = "key",
                            description = "The key used to get secret upon secret path"),
                    @JsParameter(type = String.class,
                            name = "value",
                            description = "The value to assign the secret key")
            },
            returnType = @JsReturnType(type = Promise.class,
                    genericType = String.class,
                    description = "The result of the create"
            ))
    @HostAccess.Export
    public Value createSecret(String secretPath, String key, String val) {
        Single<String> result = delegate.createSecret(secretPath, key, val);
        return jsJava.toAsyncString(result);

    }

    /**
     * Update a private secret in Secret Manager.
     * If the app is not granted UPDATE permission for the secretPath, an exception will be thrown.
     * <p>
     * SecretPath: must starts with "/", e.g. "/keys" or "keys/aws"
     * Key: is only character allowed, e.g. "kongKey" or "s3"
     * Val: is only String allowed, e.g. "kongKeyValue" or "cA&dBTdRjd84"
     *
     * @param secretPath a secretPath used to specify a full secret path
     * @param key        a key used to update secret upon secret path
     * @param val        a value paired with the secret key
     * @return An observable that displays result of updateSecret.
     */
    @JsFunction(description = "Update a private secret in Secret Manager.",
            parameters = {
                    @JsParameter(type = String.class,
                            name = "secretPath",
                            description = "The path used to specify a full secret path"),
                    @JsParameter(type = String.class,
                            name = "key",
                            description = "The key used to get secret upon secret path"),
                    @JsParameter(type = String.class,
                            name = "value",
                            description = "The value to assign the secret key")
            },
            returnType = @JsReturnType(type = Promise.class,
                    genericType = String.class,
                    description = "The result of the update"
            ))
    @HostAccess.Export
    public Value updateSecret(String secretPath, String key, String val) {
        Single<String> result = delegate.updateSecret(secretPath, key, val);
        return jsJava.toAsyncString(result);
    }

    /**
     * Delete a private secret in Secret Manager.
     * If the app is not granted DELETE permission for the secretPath, an exception will be thrown.
     * <p>
     * SecretPath: must starts with "/", e.g. "/keys" or "keys/aws"
     * Key: is only character allowed, e.g. "kongKey" or "s3"
     *
     * @param secretPath a secretPath used to specify a full secret path
     * @param key        a key used to delete secret upon secret path
     * @return An observable that displays result of deleteSecret.
     */
    @JsFunction(description = "Delete a private secret from Secret Manager.",
            parameters = {
                    @JsParameter(type = String.class,
                            name = "secretPath",
                            description = "The path used to specify a full secret path"),
                    @JsParameter(type = String.class,
                            name = "key",
                            description = "The key used to get secret upon secret path")
            },
            returnType = @JsReturnType(type = Promise.class,
                    genericType = String.class,
                    description = "The result of the delete"
            ))
    @HostAccess.Export
    public Value deleteSecret(String secretPath, String key) {
        Single<String> result = delegate.deleteSecret(secretPath, key);
        return jsJava.toAsyncString(result);
    }
}
