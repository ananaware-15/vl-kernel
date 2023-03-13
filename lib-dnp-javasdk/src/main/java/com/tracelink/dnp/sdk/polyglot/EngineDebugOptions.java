package com.tracelink.dnp.sdk.polyglot;

import com.google.common.collect.Maps;
import org.apache.commons.lang3.StringUtils;

import java.util.Map;

public class EngineDebugOptions {
    private String inspect;
    private String path;

    public String getInspect() {
        return inspect;
    }

    public EngineDebugOptions withInspect(String inspect) {
        this.inspect = inspect;
        return this;
    }

    public String getPath() {
        return path;
    }

    public EngineDebugOptions withPath(String path) {
        this.path = path;
        return this;
    }

    /**
     * Convert debug options to Map to pass to Engine builder.
     *
     * @return Map of debug options
     */
    public Map<String, String> toMap() {
        Map<String, String> map = Maps.newHashMap();
        if (StringUtils.isNoneEmpty(inspect, path)) {
            map.put("inspect", inspect);
            map.put("inspect.Path", path);
        }

        return map;
    }
}
