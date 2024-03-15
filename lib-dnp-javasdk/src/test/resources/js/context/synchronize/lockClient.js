/**
 * Handle incoming event.
 *
 * @param {*} context - DNP context
 * @param {*} event - Event data
 */
async function handleEvent(context, event) {
    context.log().debug(`Running test ${event.testName}`);

    switch (event.testName) {
        case 'testAcquire':
            return await testAcquire(context, event);
        case 'testAcquirePromise':
            return testAcquirePromise(context, event);
        default:
            throw new Error(`Invalid test ${event.testName}`);
    }
}

async function testAcquire(context, event) {
    let logger = context.log();
    let client = context.synchronization().lock(event.lockName);
    try {
        await client.tryAcquire();
        logger.info('Lock acquired');
        await client.release();
        logger.info('Lock released');
        return {};
    } catch (ex) {
        logger.error('Failed to acquire lock', ex);
        return {
            'is-error': (ex instanceof Error),
            'error-name': ex.name,
            'error': ex.message
        };
    }
}

function testAcquirePromise(context, event) {
    let logger = context.log();
    let client = context.synchronization().lock(event.lockName);

    return client.tryAcquire()
        .then((c) => {
            logger.info('Lock acquired');
            return c.release();
        })
        .then(() => {
            logger.info('Lock released');
            return {};
        })
        .catch((ex) => {
            logger.error('Failed to acquire lock', ex);
            return {
                'is-error': (ex instanceof Error),
                'error-name': ex.name,
                'error': ex.message
            };
        });
}
