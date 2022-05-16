/** Memcached get key value example **/
async function getValue(context, event) {

    const testSuccessValue = await context.worldview().memcached().get('keySuccess');

    let testErrorMessage;
    try {
        testErrorMessage = await context.worldview().memcached().get('keyError');
    } catch (error) {
        testErrorMessage = error.message;
    }

    return {
        cacheSuccess: testSuccessValue === 'value' ? testSuccessValue : 'successPathFailed',
        cacheError: testErrorMessage
    };
}

/** Memcached get collection of key value pairs example **/
async function getValues(context, event) {

    const testSuccessValue = await context.worldview().memcached().get(['keySuccess']);
    if (!testSuccessValue || !testSuccessValue.keySuccess) {
        throw new Error('Missing success key')
    }

    let testErrorMessage;
    try {
        testErrorMessage = await context.worldview().memcached().get(['keyError']);
    } catch (error) {
        testErrorMessage = error.message;
    }

    return {
        cacheSuccess: testSuccessValue,
        cacheError: testErrorMessage
    };
}

/** Memcached set key value example **/
async function setValue(context, event) {

    const testSuccessValue = await context.worldview().memcached().set('keySuccess', 5, 'value');

    if (!testSuccessValue) {
        throw new Error('keySuccess operation should be true.');
    }

    let testErrorMessage;
    try {
        testErrorMessage = await context.worldview().memcached().set('keyError', 5, 'keyErrorValue');
    } catch (error) {
        testErrorMessage = error.message;
    }

    return {
        cacheSuccess: testSuccessValue,
        cacheError: testErrorMessage
    };
}

/** Memcached delete key value example **/
async function deleteValue(context, event) {

    const testSuccessValue = await context.worldview().memcached().delete('keySuccess');
    if (testSuccessValue !== null) {
        throw new Error('Success completable should return null');
    }

    let testErrorMessage;
    try {
        testErrorMessage = await context.worldview().memcached().delete('keyError');
    } catch (error) {
        testErrorMessage = error.message;
    }

    return {
        cacheSuccess: testSuccessValue,
        cacheError: testErrorMessage
    };
}

/** Memcached delete collection of key value example **/
async function deleteValues(context, event) {

    const testSuccessValue = await context.worldview().memcached().delete(['keySuccess']);
    if (testSuccessValue !== null) {
        throw new Error('Success completable should return null');
    }

    let testErrorMessage;
    try {
        testErrorMessage = await context.worldview().memcached().delete(['keyError']);
    } catch (error) {
        testErrorMessage = error.message;
    }

    return {
        cacheSuccess: testSuccessValue,
        cacheError: testErrorMessage
    };
}

/**
 * Handle incoming event.
 *
 * @param {*} context - DNP context
 * @param {*} event - Event data
 */
async function handleEvent(context, event) {
    switch(event.message) {
        case 'getValue':
            return await getValue(context, event);
        case 'getValues':
            return await getValues(context, event);
        case 'setValue':
            return await setValue(context, event);
        case 'deleteValue':
            return await deleteValue(context, event);
        case 'deleteValues':
            return await deleteValues(context, event);
        default:
            throw new Error('Invalid message: ' + event.message);
    }
}