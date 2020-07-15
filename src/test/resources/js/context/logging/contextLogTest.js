function testTrace(context) {
    context.log().trace('Hello trace');
    context.log().trace('Hello trace format', 'trace');
    context.log().trace('Hello trace double format', 'trace1', 'trace2');
    context.log().trace('Hello trace variable format', 'trace1', 'trace2', 'trace3');
    context.log().trace('Hello trace exception', new Error('Bad things for trace'));

    return context.log().isTraceEnabled();
}
