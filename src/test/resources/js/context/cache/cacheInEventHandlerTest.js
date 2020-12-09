/**
 * Handle incoming event.
 *
 * @param {*} context - DNP context
 * @param {*} event - Event data
 */
function handleEventGetCachedValue(context, event) {
    console.log('***** Handling event on topic: ' + context.headers().event().eventTopic());
    console.log('***** Hello from handleEvent: ' + event.message);
    context.instanceCacheClient().createCache();
    console.log("%%%%%%% created cacheClient");
    console.log("size of the cache: " + context.instanceCacheClient().getCache().size())
    context.instanceCacheClient().getCache().put("hello-world:v1", "v1");
    var res = context.instanceCacheClient().getCache().get("hello-world:v1");
    console.log("value returned by the cache client: " + res);
    return {
        "response": res
    };
}

/**
 * Handle incoming event.
 *
 * @param {*} context - DNP context
 * @param {*} event - Event data
 */
function testCacheBatchOperations(context, event) {
    console.log('***** Handling event on topic: ' + context.headers().event().eventTopic());
    console.log('***** Hello from handleEvent: ' + event.message);
    context.instanceCacheClient().createCache();
    console.log("%%%%%%% created cacheClient");

    var cache = context.instanceCacheClient().getCache();
    console.log("size of the cache: " + cache.size());

    // Put multiple strings in the cache TODO use batch put instead
    cache.put("hello-world:v1", "abc");
    cache.put("good-morning:v1", "xyz");

    // Perform batch get
    var cachedValues = cache.get(["hello-world:v1", "good-morning:v1"]);
    console.log("values returned by the cache client: " + cachedValues);
    var sizeWithValues = cache.size();

    return {
        "first": {
            "values": cachedValues,
            "size": sizeWithValues
        }
    };
}