/** TLDB getOne example **/
async function getOne(context, event) {
    const readContext = context.worldview().tldb().createReadContext();
    readContext.setKeyOnly(false);

    const getOneResult = await context.worldview().tldb().getOne(event.message, readContext);
    console.log('getOneResult.dbTxId = ' + getOneResult.dbTxId);
    console.log('getOneResult.pagingInfo = ' + getOneResult.pagingInfo);

    // Facet
    for (const facet of getOneResult.facets) {
        console.log('getOneResult.facets[0].indexName = ' + facet.indexName);

        for (const pathSegment of facet.path) {
            console.log('getOneResult.facets[0].path[0] = ' + pathSegment);
        }

        console.log('getOneResult.facets[0].matchedDocsCount = ' + facet.matchedDocsCount);
        console.log('getOneResult.facets[0].childFacetsCount = ' + facet.childFacetsCount);

        for (const childFacet of facet.childFacets) {
            console.log('getOneResult.facets[0].childFacets[0].facetedName = ' + childFacet.facetedName);
            console.log('getOneResult.facets[0].childFacets[0].matchedDocsCount = ' + childFacet.matchedDocsCount);
        }
    }

    // Documents
    for (const document of getOneResult.documents) {
        console.log('getOneResult.documents[0].payload = ' + document.payload);
        console.log('getOneResult.documents[0].primaryKey = ' + document.primaryKey);
        document.payload = JSON.parse(document.payload);

        // Metadata
        console.log('getOneResult.documents[0].metadata.schemaVersion = ' + document.metadata.schemaVersion);
        console.log('getOneResult.documents[0].metadata.dataVersion = ' + document.metadata.dataVersion);
        console.log('getOneResult.documents[0].metadata.schemaId = ' + document.metadata.schemaId);
        console.log('getOneResult.documents[0].metadata.dbTxId = ' + document.metadata.dbTxId);
        console.log('getOneResult.documents[0].metadata.indexTarget = ' + document.metadata.indexTarget);
        console.log('getOneResult.documents[0].metadata.primaryKey = ' + document.metadata.primaryKey);
    }

    return getOneResult;
}

/** TLDB getOneLatest example **/
async function getOneLatest(context, event) {
    const readContext = context.worldview().tldb().createReadContext();
    const getOneResult = await context.worldview().tldb().getOneLatest(event.message, readContext);
    return getOneResult;
}

/** TLDB getMany example **/
async function getMany(context, event) {
    const readContext = context.worldview().tldb().createReadContext()
    .withKeyOnly(true)
    .withResultFields(['resultField1']);

    const getManyResult = await context.worldview().tldb().getMany([event.message], readContext);
    return getManyResult;
}

/** TLDB getManyLatest example **/
async function getManyLatest(context, event) {
    const readContext = context.worldview().tldb().createReadContext();
    readContext.setKeyOnly(true);
    readContext.setResultFields(['resultField1']);

    const result = await context.worldview().tldb().getManyLatest([event.message], readContext);
    return result;
}

/** TLDB getMany example **/
async function getManyNullContext(context, event) {
    var readContext = context.worldview().tldb().createReadContext().setKeyOnly(false);
    return await context.worldview().tldb().getMany([event.message], readContext);
}

/** TLDB scan example **/
async function scan(context, event) {
    const readContext = context.worldview().tldb().createReadContext();
    const count = 10;
    return await context.worldview().tldb().scan(event.message, count, readContext);
}

/** TLDB scanLatest example **/
async function scanLatest(context, event) {
    const readContext = context.worldview().tldb().createReadContext();
    const count = 10;
    return await context.worldview().tldb().scanLatest(event.message, count, readContext);
}

/** TLDB query example **/
async function query(context, event) {
    const readContext = context.worldview().tldb().createReadContext();

    const tldbQuery = {
        'maximumResults': 50,
        'keyFormat': 'PRIMARY_KEY',
        'pagingInfo': 'pagingInfo',
        'predicates': [{
            'type': 'PREDICATE',
            'logicalOperator': 'AND',
            'clauses': [{
                'type': 'TERM',
                'comparisonOperator': 'EQ',
                'schemaId': 'schemaId',
                'attributeName': 'attributeName',
                'constants': ['constant'],
                'ftsInfo': {
                    'value': 'value',
                    'pageIndex': 1,
                    'sortField': {
                        'sortFieldMap': {
                            'sortField': 'ASCENDING'
                        }
                    }
                }
            }]
        }]
    };

    return await context.worldview().tldb().query(tldbQuery, readContext);
}

/** TLDB query example **/
async function queryAfterTransaction(context, event) {
    const readContext = context.worldview().tldb().createReadContext();
    const dbTxId = 100;
    const tldbQuery = {
        'maximumResults': 50,
        'keyFormat': 'PRIMARY_KEY',
        'pagingInfo': 'pagingInfo',
        'predicates': [{
            'type': 'PREDICATE',
            'logicalOperator': 'AND',
            'clauses': [{
                'type': 'TERM',
                'comparisonOperator': 'EQ',
                'schemaId': 'schemaId',
                'attributeName': 'attributeName',
                'constants': ['constant'],
                'ftsInfo': {
                    'value': 'value',
                    'pageIndex': 1,
                    'sortField': {
                        'sortFieldMap': {
                            'sortField': 'ASCENDING'
                        }
                    }
                }
            }]
        }]
    };

    return await context.worldview().tldb().queryAfterTransaction(tldbQuery, dbTxId, readContext);
}

/** TLDB queryLatest example **/
async function queryLatest(context, event) {
    const readContext = context.worldview().tldb().createReadContext();

    const tldbQuery = {
        'maximumResults': 50,
        'pagingInfo': 'pagingInfo',
        'keyFormat': 'PRIMARY_KEY',
        'predicates': [{
            'type': 'PREDICATE',
            'logicalOperator': 'OR',
            'clauses': [{
                'type': 'TERM',
                'comparisonOperator': 'GE',
                'schemaId': 'schemaId',
                'attributeName': 'attributeName',
                'constants': ['constant'],
                'ftsInfo': {
                    'value': 'value',
                    'pageIndex': 1,
                    'sortField': {
                        'sortFieldMap': {
                            'sortField': 'DESCENDING'
                        }
                    }
                }
            }]
        }]
    };

    return await context.worldview().tldb().queryLatest(tldbQuery, readContext);
}

/** TLDB insertOne example **/
async function insertOne(context, event) {
    const writeContext = context.worldview().tldb().createWriteContext();
    const result = await context.worldview().tldb().insertOne(event.message, writeContext);

    console.log('result.dbTxId = ' + result.dbTxId);

    // Documents
    for (const document of result.documents) {
       console.log('result.documents[0].payload = ' + document.payload);
       console.log('result.documents[0].primaryKey = ' + document.primaryKey);

       // Metadata
       console.log('result.documents[0].metadata.schemaVersion = ' + document.metadata.schemaVersion);
       console.log('result.documents[0].metadata.dataVersion = ' + document.metadata.dataVersion);
       console.log('result.documents[0].metadata.schemaId = ' + document.metadata.schemaId);
       console.log('result.documents[0].metadata.dbTxId = ' + document.metadata.dbTxId);
       console.log('result.documents[0].metadata.indexTarget = ' + document.metadata.indexTarget);
       console.log('result.documents[0].metadata.primaryKey = ' + document.metadata.primaryKey);
    }
    return result;
}

/** TLDB insertMany example **/
async function insertMany(context, event) {
    const writeContext = context.worldview().tldb().createWriteContext()
        .withSkipVerChk(true);

    const result = await context.worldview().tldb().insertMany([event.message], writeContext);
    return result;
}

/** TLDB saveOne example **/
async function saveOne(context, event) {
    const writeContext = context.worldview().tldb().createWriteContext();
    const result = await context.worldview().tldb().saveOne(event.message, writeContext);
    return result;
}

/** TLDB saveMany example **/
async function saveMany(context, event) {
    const writeContext = context.worldview().tldb().createWriteContext();
    writeContext.setSkipVerChk(true);

    const result = await context.worldview().tldb().saveMany([event.message], writeContext);
    return result;
}

/** TLDB deleteOne example **/
async function deleteOne(context, event) {
    const writeContext = context.worldview().tldb().createWriteContext();
    const result = await context.worldview().tldb().deleteOne(event.message, writeContext);

    console.log('result.dbTxId = ' + result.dbTxId);

    // Keys
    for (const key of result.keys) {
       console.log('result.documents[0].keys[0] = ' + key);
    }
    return result;
}

/** TLDB deleteMany example **/
async function deleteMany(context, event) {
    const writeContext = context.worldview().tldb().createWriteContext();
    const result = await context.worldview().tldb().deleteMany([event.message], writeContext);
    return result;
}

/** TLDB batchWrite example **/
async function batchWrite(context, event) {
    const writeContext = context.worldview().tldb().createWriteContext()
        .withSkipVerChk(true);

    const writeOptions = context.worldview().tldb().createWriteContext()
        .withCreateIfNotExist(true);

    const batch = context.worldview().tldb().createWriteBatch()
        .create('createJson')
        .create(['createJson'])
        .create('createJson', writeOptions)
        .create(['createJson'], writeContext)
        .update('updateJson')
        .update(['updateJson'])
        .update('updateJson', writeOptions)
        .update(['updateJson'], writeContext)
        .save('saveJson')
        .save(['saveJson'])
        .save('saveJson', writeOptions)
        .save(['saveJson'], writeContext)
        .delete('deleteJson')
        .delete(['deleteJson'])
        .delete('deleteJson', writeOptions)
        .delete(['deleteJson'], writeContext);

    const result = await context.worldview().tldb().batchWrite(batch, writeContext);

    console.log('result.dbTxId = ' + result.dbTxId);

    // Deleted Keys
    for (const deletedKey of result.deletedPrimaryKeys) {
        console.log('result.deletedPrimaryKeys[0] = ' + deletedKey);
    }

    // Documents
    for (const document of result.documents) {
       console.log('result.documents[0].payload = ' + document.payload);
       console.log('result.documents[0].primaryKey = ' + document.primaryKey);

       // Metadata
       console.log('result.documents[0].metadata.schemaVersion = ' + document.metadata.schemaVersion);
       console.log('result.documents[0].metadata.dataVersion = ' + document.metadata.dataVersion);
       console.log('result.documents[0].metadata.schemaId = ' + document.metadata.schemaId);
       console.log('result.documents[0].metadata.dbTxId = ' + document.metadata.dbTxId);
       console.log('result.documents[0].metadata.indexTarget = ' + document.metadata.indexTarget);
       console.log('result.documents[0].metadata.primaryKey = ' + document.metadata.primaryKey);
    }
    return result;
}

/** TLDB getById example **/
async function getById(context, event) {
    const readContext = context.worldview().tldb().createReadContext();
    readContext.setKeyOnly(false);
    const getByIdResult = await context.worldview().tldb().getById(event.message, ["schemaId1", "schemaId2"], readContext);
    console.log('getByIdResult.dbTxId = ' + getByIdResult.dbTxId);
    console.log('getByIdResult.schemaIds = ' + getByIdResult.schemaIds);

    return getByIdResult;
}

/** TLDB getByIdAfterTransaction example **/
async function getByIdAfterTransaction(context, event) {
    const readContext = context.worldview().tldb().createReadContext();
    readContext.setKeyOnly(false);
    const getByIdAfterTransactionResult = await context.worldview().tldb().getByIdAfterTransaction(event.message, ["schema1", "schema2"], 1049, readContext);
    console.log('getByIdAfterTransactionResult.dbTxId = ' + getByIdAfterTransactionResult.dbTxId);
    console.log('getByIdAfterTransactionResult.schemaIds = ' + getByIdAfterTransactionResult.schemaIds);

    return getByIdAfterTransactionResult;
}

/** TLDB getByIdLatest example **/
async function getByIdLatest(context, event) {
    const readContext = context.worldview().tldb().createReadContext();
    readContext.setKeyOnly(false);

    const getByIdLatestResult = await context.worldview().tldb().getByIdLatest(event.message, ["schema1", "schema2"], readContext);
    console.log('getByIdLatestResult.dbTxId = ' + getByIdLatestResult.dbTxId);
    console.log('getByIdLatestResult.schemaIds = ' + getByIdLatestResult.schemaIds);

    return getByIdLatestResult;
}

/** TLDB insertOne overload example **/
async function insertOneOverload(context, event, bypassWorkflow) {
    const writeContext = context.worldview().tldb().createWriteContext();
    const result = await context.worldview().tldb().insertOne(event.message, writeContext, true);

    console.log('result.dbTxId = ' + result.dbTxId);

    // Documents
    for (const document of result.documents) {
       console.log('result.documents[0].payload = ' + document.payload);
       console.log('result.documents[0].primaryKey = ' + document.primaryKey);

       // Metadata
       console.log('result.documents[0].metadata.schemaVersion = ' + document.metadata.schemaVersion);
       console.log('result.documents[0].metadata.dataVersion = ' + document.metadata.dataVersion);
       console.log('result.documents[0].metadata.schemaId = ' + document.metadata.schemaId);
       console.log('result.documents[0].metadata.dbTxId = ' + document.metadata.dbTxId);
       console.log('result.documents[0].metadata.indexTarget = ' + document.metadata.indexTarget);
       console.log('result.documents[0].metadata.primaryKey = ' + document.metadata.primaryKey);
    }
    return result;
}

/** TLDB saveOneOverload example **/
async function saveOneOverload(context, event, bypassWorkflow) {
    const writeContext = context.worldview().tldb().createWriteContext();
    const result = await context.worldview().tldb().saveOne(event.message, writeContext, false);
    return result;
}

/**
 * Handle incoming event.
 *
 * @param {*} context - DNP context
 * @param {*} event - Event data
 */
async function handleEvent(context, event) {
    switch(event.message) {
        case 'getOne':
            return await getOne(context, event);
        case 'getOneLatest':
            return await getOneLatest(context, event);
        case 'getMany':
            return await getMany(context, event);
        case 'getManyLatest':
            return await getManyLatest(context, event);
        case 'getManyNullContext':
            return await getManyNullContext(context, event);
        case 'scan':
            return await scan(context, event);
        case 'scanLatest':
            return await scanLatest(context, event);
        case 'query':
            return await query(context, event);
        case 'queryAfterTransaction':
            return await queryAfterTransaction(context, event);
        case 'queryLatest':
            return await queryLatest(context, event);
        case 'insertOne':
            return await insertOne(context, event);
        case 'insertMany':
            return await insertMany(context, event);
        case 'saveOne':
            return await saveOne(context, event);
        case 'saveMany':
            return await saveMany(context, event);
        case 'deleteOne':
            return await deleteOne(context, event);
        case 'deleteMany':
            return await deleteMany(context, event);
        case 'batchWrite':
            return await batchWrite(context, event);
        case 'getById':
            return await getById(context, event);
        case 'getByIdAfterTransaction':
            return await getByIdAfterTransaction(context, event);
        case 'getByIdLatest':
            return await getByIdLatest(context, event);
        case 'insertOneOverload':
            return await insertOneOverload(context, event, true);
        case 'saveOneOverload':
            return await saveOneOverload(context, event, true);
        default:
            throw new Error('Invalid message: ' + event.message);
    }
}