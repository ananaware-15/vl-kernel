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
        case 'testTimer':
            return testTimer(context, event);
        default:
            throw new Error(`Invalid test ${event.testName}`);
    }
}

function testCounter(context, event) {
    let tags = {
        userId: '12345'
    };
    let counter = context.metric().counter("test", tags);
        return {
            'count': counter.count()
        };
}

function testCounterWithIncrements(context, event) {
    let counter = context.metric().counter("test2");
    for (let i = 0; i < event.numIncrements; i++) {
            counter.increment(1)
    }

    let measurements = counter.measure();
    return {
        'count': counter.count(),
        'measurements': measurements,
        'measurements0_statistic': measurements[0].statistic,
        'measurements0_value': measurements[0].value
    };
}

function testFunctionalCounter(context, event) {
    const testObj = {
        'value' : 0,
        incrementValue: function() {
            this.value = this.value + 1;
        }
    };

    let counter = context.metric().counter("test3", testObj, o=>o.value);
    for (let i = 0; i < event.numIncrements; i++) {
        testObj.incrementValue()
    }
    return {
        'count': counter.count()
    };
}

function testSummary(context, event) {
    let summary = context.metric().summary("test");
    event.records.forEach(element => summary.record(element))

    return {
        'count': summary.count(),
        'mean': summary.mean(),
        'max': summary.max(),
        'totalAmount': summary.totalAmount(),
    };
}

function testTimer(context, event) {
    let tags = {
        userId: '12345'
    };

    let sample = context.metric().startTimer();
    let timer = context.metric().timer("test", tags);
    event.records.forEach(element => timer.record(element))

    let timer2 = context.metric().timer("test2");
    sample.stop(timer2);

    return {
        'count' : timer.count(),
        'totalTime' : timer.totalTime(),
        'mean' : timer.mean(),
        'max' : timer.max(),
        'count2' : timer2.count(),
        'totalTime2' : timer2.totalTime(),
        'mean2' : timer2.mean(),
        'max2' : timer2.max()
    };
}