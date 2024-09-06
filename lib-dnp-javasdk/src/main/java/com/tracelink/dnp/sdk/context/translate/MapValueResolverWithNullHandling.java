package com.tracelink.dnp.sdk.context.translate;

import com.github.jknack.handlebars.ValueResolver;
import com.github.jknack.handlebars.context.MapValueResolver;
import java.util.Map;
import java.util.Set;

public class MapValueResolverWithNullHandling implements ValueResolver {

    public static final MapValueResolverWithNullHandling INSTANCE = new MapValueResolverWithNullHandling();

    @Override
    // TL-48816 properly handle nulls so they don't fall through
    // to other registered resolvers
    public Object resolve(final Object context, final String name) {
        var object = MapValueResolver.INSTANCE.resolve(context, name);
        if (UNRESOLVED.equals(object)
                && context instanceof Map
                && ((Map) context).containsKey(name)) {
            return null;
        }
        return object;
    }

    @Override
    public Object resolve(Object context) {
        return MapValueResolver.INSTANCE.resolve(context);
    }

    @Override
    public Set<Map.Entry<String, Object>> propertySet(Object context) {
        return MapValueResolver.INSTANCE.propertySet(context);
    }
}
