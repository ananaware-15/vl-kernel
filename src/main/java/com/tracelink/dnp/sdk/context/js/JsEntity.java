package com.tracelink.dnp.sdk.context.js;

import com.tracelink.dnp.utils.functional.Try;
import org.graalvm.polyglot.Context;
import org.graalvm.polyglot.Engine;
import org.graalvm.polyglot.Source;
import org.graalvm.polyglot.Value;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Paths;

public class JsEntity {
    private static final String JS = "js";
    private final Engine engine;
    private final Context context;
    private final String sourceCodeLocation;
    private String sourceCode;

    /**
     * @param sourceCodeLocation the location of java script source code.
     */
    public JsEntity(String sourceCodeLocation) {
        this.engine = Engine.newBuilder().build();
        this.context = Context.newBuilder(JS).engine(this.engine).build();
        this.sourceCodeLocation = sourceCodeLocation;
        Try.run(this::reloadSourceFile).orElseThrow(RuntimeException::new);
    }

    public final void reloadSourceFile() throws IOException {
        this.sourceCode = Files.readString(Paths.get(this.sourceCodeLocation));
    }

    public Context getContext() {
        return context;
    }

    /**
     * Executes a java script function of the source code of this entity.
     *
     * @param funcName the java script function name to be executed.
     * @param funcArgs the java script args of the function to be executed.
     * @return returns a Try with graal Value of the execution result.
     */
    public Try<Value> execute(String funcName, Object... funcArgs) {
        return Try.of(() -> {
            Source source = Source.newBuilder(JS, this.sourceCode, this.sourceCodeLocation).build();
            this.context.eval(source);
            Value jsFunction = this.context.getBindings(JS).getMember(funcName);
            return jsFunction.execute(funcArgs);
        });
    }
}
