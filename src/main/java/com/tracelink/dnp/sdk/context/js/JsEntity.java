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
    private final Context context;
    private final String sourceCodeLocation;
    private Source sourceCode;

    /**
     * @param sourceCodeLocation the location of java script source code.
     */
    public JsEntity(String sourceCodeLocation) {
        Engine engine = Engine.newBuilder().build();
        this.context = Context.newBuilder(JS).engine(engine).build();
        this.sourceCodeLocation = sourceCodeLocation;
        Try.run(this::reloadSourceFile).orElseThrow(RuntimeException::new);
    }

    /**
     * @throws IOException if the sourceCodeLocation file cannot be found or read.
     */
    public final void reloadSourceFile() throws IOException {
        this.sourceCode = Source.newBuilder(JS,
                Files.readString(Paths.get(this.sourceCodeLocation)),
                this.sourceCodeLocation).build();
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
            this.context.eval(sourceCode);//this is evaluated the first time then it is used from cache.
            Value jsBinding = this.context.getBindings(JS);
            if (jsBinding.hasMember(funcName)) {
                Value jsFunction = jsBinding.getMember(funcName);
                return jsFunction.execute(funcArgs);
            } else {
                throw new UnsupportedOperationException(funcName);
            }
        });
    }
}
