const process = require('process');

async function testGlobalProcess() {
    let foo = process.properties.foo;
    process.properties.foo = foo + '!';

    process.nextTick(callback, 'foobar', 1, true);

    return {
        foo: foo,
        engine: process.engine
    }
}

function callback (text, index, success) {
    console.log(`callback text=${text} index=${index} success=${success}`);
}

module.exports = {
    testGlobalProcess
};
