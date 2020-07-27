package com.tracelink.dnp.sdk.graal;

import com.google.common.collect.Lists;
import com.oracle.truffle.js.runtime.JSErrorType;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.context.js.JsError;
import com.tracelink.dnp.sdk.utils.JsUtils;
import com.tracelink.dnp.utils.RxUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.TypeReferences;
import io.reactivex.Single;
import org.apache.commons.collections4.MapUtils;
import org.graalvm.polyglot.Context;
import org.graalvm.polyglot.Value;
import org.graalvm.polyglot.proxy.ProxyExecutable;

import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.concurrent.CompletableFuture;
import java.util.function.Function;
import java.util.stream.Collectors;

public class GraalEventContext {

    public static final String EVENT_HANDLER_NAME = "handleEvent";

    private final Value handleEventFunction;
    private final DnpContextJs dnpContextJs;
    private final Context context;

    /**
     * Construct GraalEventContext.
     *
     * @param dnpContextJs        - JS DNP context
     * @param context             - Graal context
     * @param handlerFunctionName - JavaScript function name
     */
    public GraalEventContext(DnpContextJs dnpContextJs, Context context, String handlerFunctionName) {
        this.dnpContextJs = dnpContextJs.init(context);
        this.context = context;
        this.handleEventFunction = context.getBindings(JsUtils.LANG).getMember(handlerFunctionName);
    }

    public Context getContext() {
        return context;
    }

    /**
     * Handle an incoming event.
     *
     * @param jsonInputEvent - Input
     * @return Event handler result
     */
    public Single<String> handleEvent(String jsonInputEvent) {
        final CompletableFuture<String> future = new CompletableFuture<>();

        Try.of(() -> JsUtils.wrapObjectForJavaScript(jsonInputEvent))
                .map(event -> handleEventFunction.execute(dnpContextJs, event))
                .filter(promise -> promise.hasMember("then"))
                .onSuccess(promise -> promise.invokeMember("then",
                        (ProxyExecutable) (args) -> {
                            getReturnValue(args[0])
                                    .onSuccess(future::complete)
                                    .onFailure(future::completeExceptionally);
                            return null;
                        }, (ProxyExecutable) (args) -> {
                            getException(args[0])
                                    .onSuccess(future::completeExceptionally)
                                    .onFailure(future::completeExceptionally);
                            return null;
                        }))
                .recoverWith(ex -> ex instanceof NoSuchElementException
                        ? Try.failure(genError("Invalid return type"))
                        : Try.failure(ex))
                .onFailure(future::completeExceptionally);

        return RxUtils.fromFuture(future);
    }

    private Try<String> getReturnValue(Value arg) {
        return Try.ofNullable(arg)
                .filter(x -> !x.isNull())
                .map(x -> x.as(Map.class))
                .filter(MapUtils::isNotEmpty)
                .flatMap(Json::encode)
                .recoverWith(ex -> ex instanceof NoSuchElementException
                        ? Try.failure(genError("No data returned"))
                        : Try.failure(ex));
    }

    private Try<Throwable> getException(Value arg) {
        return Try.ofNullable(arg)
                .flatMap(this::getReturnValue)
                .flatMap(json -> Json.decodeValue(json, TypeReferences.MAP_STRING_OBJECT))
                .map(map -> JsError.fromMap(map).toThrowable())
                .recoverWith(ex -> getJavaScriptError(arg));
    }

    private Try<Throwable> getJavaScriptError(Value arg) {
        return Try.of(() -> {
            JsError jsError = null;

            // See if it is a JavaScript Error
            if (arg.hasMember("name") && arg.hasMember("message")) {
                String name = arg.getMember("name").asString();
                String message = arg.getMember("message").asString();
                String stack = Try.ofNullable(arg.getMember("stack"))
                        .mapTry(Value::asString)
                        .map(st -> st.split("\n"))
                        .map((Function<String[], List<String>>) Lists::newArrayList)
                        .map(list -> {
                            list.remove(0);
                            list = list.stream().map(String::trim).collect(Collectors.toList());
                            return String.join("\t", list);
                        })
                        .getOrElseGet(th -> "");

                // If "name" is a JSErrorType then this is a JavaScript error
                jsError = Try.of(() -> JSErrorType.valueOf(name))
                        .map(err -> "JavaScript error '" + name + ": " + message + "' " + stack)
                        .map(this::genJsError)
                        .getOrElseGet(th -> null);
            }

            if (jsError == null) {
                jsError = Try.of(arg::asString)
                        .map(this::genJsError)
                        .getOrElseGet(ex -> genJsError("JavaScript unknown error"));
            }

            return jsError.toThrowable();
        });
    }

    private JsError genJsError(String msg) {
        return new JsError(genError(msg));
    }

    private IllegalArgumentException genError(String msg) {
        return new IllegalArgumentException(
                String.format("[%s] %s", dnpContextJs.headers().event().eventTopic(), msg));
    }
}
