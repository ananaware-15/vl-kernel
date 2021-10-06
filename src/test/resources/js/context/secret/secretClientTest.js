/**
 * Handle incoming event.
 *
 * @param {*} context - DNP context
 * @param {*} event - Event data
 */
async function handleEvent(context, event) {
    context.log().debug(`Running test ${event.testName}`);

    switch (event.testName) {
        case 'testGetGlobalSecret':
            return await testGetGlobalSecret(context, event);
        case 'testGetSecret':
            return await testGetSecret(context, event);
        case 'testCreateSecret':
            return await testCreateSecret(context, event);
        case 'testUpdateSecret':
            return await testUpdateSecret(context, event);
        case 'testDeleteSecret':
            return await testDeleteSecret(context, event);
        default:
            throw new Error(`Invalid test ${event.testName}`);
    }
}

async function testGetGlobalSecret(context, event) {
    let result = await context.secret().getGlobalSecret(event.path, event.key);
    return {
        'result': result
    };
}

async function testGetSecret(context, event) {
    let result = await context.secret().getSecret(event.path, event.key);
    return {
        'result': result
    };
}

async function testCreateSecret(context, event) {
    let result = await context.secret().createSecret(event.path, event.key, event.value);
    return {
        'result': result
    };
}

async function testUpdateSecret(context, event) {
    let result = await context.secret().updateSecret(event.path, event.key, event.value);
    return {
        'result': result
    };
}

async function testDeleteSecret(context, event) {
    let result = await context.secret().deleteSecret(event.path, event.key);
    return {
        'result': result
    };
}
