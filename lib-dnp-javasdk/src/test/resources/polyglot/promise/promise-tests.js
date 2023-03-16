import { BadRequestError } from '@tracelink/lib-commons/errors';

async function testJson(ctx) {
    ctx.log('testJson');
    try {
        const value = await ctx.getValue();
        ctx.log(`Success: ${value.id} ${value.name} ${JSON.stringify(value)}`);
        return {
            id: value.id,
            name: value.name,
            value: value
        };
    } catch (err) {
        ctx.log(`Error (${err instanceof BadRequestError}): ${err.name}: ${err.message}`);
        ctx.log(err.stack);
        throw err;
    }
}

async function testString(ctx) {
    ctx.log('testString');
    try {
        const value = await ctx.getValue();
        ctx.log(`Success: ${value}`);
        return {
            value: value
        };
    } catch (err) {
        ctx.log(`Error (${err instanceof BadRequestError}): ${err.name}: ${err.message}`);
        ctx.log(err.stack);
        throw err;
    }
}

module.exports = {
    testJson,
    testString
};
