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

    // Perform batch put
    cache.put({ "hello-world:v1": "abc", "good-morning:v1": "xyz" })

    // Perform batch get
    var firstValues = cache.get(["hello-world:v1", "good-morning:v1"]);
    console.log("values returned by the cache client: " + firstValues);
    var firstSize = cache.size();

    // Perform batch remove
    cache.remove(["hello-world:v1", "good-morning:v1"]);
    var secondValues = cache.get(["hello-world:v1", "good-morning:v1"]);
    var secondSize = cache.size();

    return {
        "first": {
            "values": firstValues,
            "size": firstSize
        },
        "second": {
            "values": secondValues,
            "size": secondSize
        }
    };
}

/**
* Handle incoming event.
*
* @param {*} context - DNP context
* @param {*} event - Event data
*/
function testCreateCacheWithLoadFunction(context, event) {
    console.log('***** Handling event on topic: ' + context.headers().event().eventTopic());
    console.log('***** Hello from handleEvent: ' + event.message);

    const loadFunction = (param1) => {
        let a = 1;
        return a + param1;
    }

    context.instanceCacheClient().createCache(loadFunction);

    console.log("%%%%%%% created cacheClient");

    var cache = context.instanceCacheClient().getCache();
    console.log("size of the cache: " + cache.size());

    var firstValues = cache.get("hello-world:v1", "good-morning:v1"]);
    console.log("values returned by the cache client: " + firstValues);
    var firstSize = cache.size();

    // Perform batch remove
    cache.remove(["hello-world:v1", "good-morning:v1"]);
    var secondValues = cache.get(["hello-world:v1", "good-morning:v1"]);
    var secondSize = cache.size();

    return {
        "first": {
            "values": firstValues,
            "size": firstSize
        },
        "second": {
            "values": secondValues,
            "size": secondSize
        }
    };
}


