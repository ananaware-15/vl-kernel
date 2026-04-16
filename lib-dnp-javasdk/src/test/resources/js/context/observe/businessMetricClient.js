const uuid = require('uuid').v4;

/**
 * Handle incoming event.
 *
 * @param {*} context - DNP context
 * @param {*} event - Event data
 */
async function handleEvent(context, event) {
    context.log().debug(`Running test ${event.testName}`);
    switch (event.testName) {
        case 'testEmitMetric':
            return await testEmitMetric(context, event);
        case 'testEmitMetrics':
            return await testEmitMetrics(context, event);
        default:
            throw new Error(`Invalid test ${event.testName}`);
    }
}

async function testEmitMetric(context, event) {
    const metric = generateMetric(1);
    await context.observe().businessMetric().emitMetric(metric);
    return metric;
}

async function testEmitMetrics(context, event) {
    const metrics = Array.from({ length: event.count }, (_, i) => generateMetric(i));
    if (event.clearSchemaId) {
        metrics[event.clearSchemaId].schemaId = '';
    }

    await context.observe().businessMetric().emitMetrics(metrics);
    return {
        metrics: metrics
    }
}

function generateMetric(idx) {
    return {
        id: uuid(),
        schemaId: 'unit-test:myMetric',
        schemaVersion: 1,
        dataVersion: 1,
        data: {
            name: `name:${idx}`,
            value: `value:${idx}`
        }
    }
}