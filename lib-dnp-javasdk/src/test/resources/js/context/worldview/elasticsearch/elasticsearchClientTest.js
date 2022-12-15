/**
 * Handle incoming event.
 *
 * @param {*} context - DNP context
 * @param {*} event - Event data
 */
async function handleEvent(context, event) {
    const elasticsearch = context.worldview().elasticsearch();

    switch (event.type) {
        case 'index':
            return await index(elasticsearch, event);
        case 'create':
            return await create(elasticsearch, event);
        case 'update':
            return await update(elasticsearch, event);
        case 'delete':
            return await deleteDocument(elasticsearch, event);
        case 'get':
            return await get(elasticsearch, event);
        case 'search':
            return await search(elasticsearch, event);
        default:
            throw new Error('Invalid event type: ' + event.type);
    }

    async function index(elasticsearch, event) {
        let result = await elasticsearch.index(event.indexType, event.payload);
        return {
            'good': JSON.stringify(result),
            'firstDocId': result.jsBulkItemResponses[0].id,
            'hasFailures': result.hasFailures,
            'tookInMillis': result.tookInMillis,
            'ingestTookInMillis': result.ingestTookInMillis,
            'opType': result.jsBulkItemResponses[0].opType,
            'failureRestStatus': result.jsBulkItemResponses[0].failureRestStatus,
            'failureMessage': result.jsBulkItemResponses[0].failureMessage
        };
    }

    async function create(elasticsearch, event) {
        let result = await elasticsearch.create(event.indexType, event.payload);
        return {
            'good': JSON.stringify(result),
            'firstDocId': result.jsBulkItemResponses[0].id,
            'hasFailures': result.hasFailures,
            'tookInMillis': result.tookInMillis,
            'ingestTookInMillis': result.ingestTookInMillis,
            'hasFailures': result.hasFailures,
            'failureRestStatus': result.jsBulkItemResponses[0].failureRestStatus,
            'failureMessage': result.jsBulkItemResponses[0].failureMessage
        };
    }

    async function update(elasticsearch, event) {
        let result = await elasticsearch.update(event.indexType, event.payload);
        return {
            'good': JSON.stringify(result),
            'firstDocId': result.jsBulkItemResponses[0].id,
            'hasFailures': result.hasFailures,
            'tookInMillis': result.tookInMillis,
            'ingestTookInMillis': result.ingestTookInMillis,
            'hasFailures': result.hasFailures,
            'failureRestStatus': result.jsBulkItemResponses[0].failureRestStatus,
            'failureMessage': result.jsBulkItemResponses[0].failureMessage
        };
    }

    async function deleteDocument(elasticsearch, event) {
        let result = await elasticsearch.delete(event.indexType, event.keys);
        return {
            'good': JSON.stringify(result),
            'hasFailures': result.hasFailures,
            'tookInMillis': result.tookInMillis,
            'ingestTookInMillis': result.ingestTookInMillis,
            'hasFailures': result.hasFailures,
            'responseResult': result.jsBulkItemResponses[0].responseResult
        };
    }

    async function get(elasticsearch, event) {
        let result = await elasticsearch.get(event.indexType, event.keys);
        if (result.jsMultiGetItemResponses.length > 0) {
            return {
                'good': JSON.stringify(result),
                'queryDocId': result.jsMultiGetItemResponses[0].id,
                'sourceAsMapKey': "sourceAsMap" in result.jsMultiGetItemResponses[0] ?
                    result.jsMultiGetItemResponses[0].sourceAsMap.schemaId + "_" +
                    result.jsMultiGetItemResponses[0].sourceAsMap.id : 'N/A',
                'found': result.jsMultiGetItemResponses[0].found
            };
        } else {
            return {
                'good': JSON.stringify(result)
            };
        }
    }

    async function search(elasticsearch, event) {
        let result = await elasticsearch.search(event.indexType, event.queryObject);
        return {
            'good': JSON.stringify(result, (key, value) =>
                typeof value === 'bigint' ? value.toString() : value),
            'totalHits': result.jsSearchHits.jsTotalHits.value,
            'firstDocId': result.jsSearchHits.hits[0].id,
            'firstDnpPlayerAge': "dnpPlayer" in result.jsSearchHits.hits[0].sourceAsMap ? result.jsSearchHits.hits[0].sourceAsMap.dnpPlayer.age: 'N/A',
            'firstDnpPlayerFirstName': "dnpPlayer" in result.jsSearchHits.hits[0].sourceAsMap ? result.jsSearchHits.hits[0].sourceAsMap.dnpPlayer.firstName: 'N/A',
            'firstDnpPlayerLastName': "dnpPlayer" in result.jsSearchHits.hits[0].sourceAsMap ? result.jsSearchHits.hits[0].sourceAsMap.dnpPlayer.lastName : 'N/A',
            'firstDnpPlayerSortValues': "sortValues" in result.jsSearchHits.hits[0] ? result.jsSearchHits.hits[0].sortValues: 'N/A',
            'avgAge': "jsAggregations" in result && "avg_age" in result.jsAggregations.asMap ? result.jsAggregations.asMap.avg_age.valueAsString : 'N/A',
            'country': "jsAggregations" in result && "country" in result.jsAggregations.asMap ? result.jsAggregations.asMap.country.buckets[0].keyAsString : 'N/A'
        };
    }
}
