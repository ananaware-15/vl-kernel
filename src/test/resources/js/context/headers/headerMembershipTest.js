async function handleEvent(context, event) {
    const eventHeaders = context.headers().event();

    const companyMemberships = eventHeaders.companyMemberships();
    console.log('Company Memberships Length: ' + companyMemberships.length);
    console.log('Company Memberships: ' + companyMemberships)
    const membership1 = companyMemberships[0];
    console.log('Membership 1: ' + membership1);
    console.log('Membership 1 Network Node ID: ' + membership1.networkNodeId());

    const callStack = eventHeaders.stack();
    console.log('Call Stack Length: ' + callStack.length)
    return "done";
}