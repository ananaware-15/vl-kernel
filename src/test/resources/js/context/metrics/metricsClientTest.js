/**
 * Handle incoming event.
 *
 * @param {*} context - DNP context
 * @param {*} event - Event data
 */

function handleEvent(context, event) {
    context.log().debug(`Running test ${event.testName}`);
    switch (event.testName) {
        case 'testCounter':
            return testCounter(context, event);
        case 'testCounterWithIncrements':
            return testCounterWithIncrements(context, event);
        case 'testFunctionalCounter':
            return testFunctionalCounter(context, event);
        case 'testSummary':
            return testSummary(context, event);
        case 'testGauge':
            return testGauge(context, event);
        case 'testTimer':
            return testTimer(context, event);
        default:
            throw new Error(`Invalid test ${event.testName}`);
    }
}

function testCounter(context, event) {
    let counter = context.metric().counter("success");
        return {
            'count': counter.count()
        };
}

function testCounterWithIncrements(context, event) {
    let counter = context.metric().counter("success");
    for (let i = 0; i < event.numIncrements; i++) {
            counter.increment(1)
    }
    return {
        'count': counter.count()
    };
}

function testFunctionalCounter(context, event) {
    const obj = {
        'value' : 5
    }
    let counter = context.metric().counter("success", obj, o=>o.value);
        return {
            'count': counter.count()
        };
}

function testSummary(context, event) {
    let summary = context.metric().summary("success");
    summary.mean()
    summary.max()
    summary.totalAmount()
    summary.record(1)
    return {
        'summary': summary.count()
    };
}

function testGauge(context, event) {
    const obj = {
        'value' : 5
    }
    let gauge = context.metric().gauge("test", obj, o => o.value);
    return {
        'gauge': gauge.value
    };
}

function testTimer(context, event) {
    let timer = context.metric().timer("handleEvent");
    timer.record(10)
    timer.totalTime()
    timer.mean()
    timer.max()

    return {
        'timer': timer.count()
    };
}