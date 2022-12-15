package com.tracelink.dnp.sdk.utils;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import org.apache.commons.lang3.StringUtils;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;

public class ContextLoggerOutputStream extends ByteArrayOutputStream {

    private final ContextLogger logger;

    public ContextLoggerOutputStream(ContextLogger logger) {
        this.logger = logger;
    }

    @Override
    public void flush() throws IOException {
        super.flush();

        String msg = this.toString(StandardCharsets.UTF_8);
        if (StringUtils.isNotEmpty(msg)) {
            logger.info(msg);
        }

        this.reset();
    }

    @Override
    public void close() throws IOException {
        this.flush();
        super.close();
    }
}
