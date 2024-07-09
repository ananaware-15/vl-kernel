package com.tracelink.dnp.sdk.context;

import com.google.common.collect.Lists;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.context.js.rx.JavaScriptSnippetEntity;
import com.tracelink.dnp.sdk.polyglot.ApplicationCoordinator;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Single;
import org.apache.commons.io.FileUtils;

import java.io.File;
import java.nio.charset.Charset;
import java.util.List;

public class JsTestEntity extends JavaScriptSnippetEntity {

    private final ApplicationCoordinator applicationCoordinator;
    private final DnpContextJs dnpContextJs;
    private final String sourceCodeLocation;
    private final String funcName;

    public JsTestEntity(String sourceCodeLocation,
                        ApplicationCoordinator applicationCoordinator,
                        DnpContextJs dnpContextJs) {
        this(sourceCodeLocation, applicationCoordinator, dnpContextJs, "handleEvent");
    }

    public JsTestEntity(String sourceCodeLocation,
                        ApplicationCoordinator applicationCoordinator,
                        DnpContextJs dnpContextJs,
                        String funcName) {
        super(readFile(sourceCodeLocation), funcName);

        this.applicationCoordinator = applicationCoordinator;
        this.dnpContextJs = dnpContextJs;
        this.sourceCodeLocation = sourceCodeLocation;
        this.funcName = funcName;
    }

    @Override
    public String getName() {
        return sourceCodeLocation;
    }

    public Single<String> asyncExecute() {
        return asyncExecute("");
    }

    public Single<String> asyncExecute(String jsonInputEvent) {
        List<Object> args = Lists.newArrayList();
        args.add(dnpContextJs);
        args.add(jsonInputEvent);

        return asyncExecute(args);
    }

    public Single<String> asyncExecute(Object data) {
        List<Object> args = Lists.newArrayList();
        args.add(dnpContextJs);
        args.add(data);

        return asyncExecute(args);
    }

    private Single<String> asyncExecute(List<Object> args) {
        return applicationCoordinator.executeEntity(this, dnpContextJs, 60000, funcName, args.toArray());
    }

    private static String readFile(String sourceCodeLocation) {
        return Try.of(() -> FileUtils.readFileToString(new File(sourceCodeLocation), Charset.defaultCharset()))
                .orElseThrow(RuntimeException::new);
    }
}
