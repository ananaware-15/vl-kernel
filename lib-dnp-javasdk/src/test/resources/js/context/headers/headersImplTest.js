/**
 * Handle incoming event.
 *
 * @param {*} context - DNP context
 * @param {*} event - Event data
 */
function handleEvent(context, event) {
    switch (event.message) {
        case 'getEventHeader':
            return getEventHeader(context, event);
        case 'getCompanyMemberships':
            return getCompanyMemberships(context, event);
        case 'getApplicationMemberships':
            return getApplicationMemberships(context, event);
        case 'getProcessNetworkMemberships':
            return getProcessNetworkMemberships(context, event);
        case 'getCallStack':
            return getCallStack(context, event);
        default:
            throw new Error('Invalid message: ' + event.message);
    }
}

/**
 * Retrieve and return the general event header values.
 *
 * @param {*} context - DNP context
 * @param {*} event - Event data
 */
function getEventHeader(context, event) {
    const eventHeaders = context.headers().event();

    return {
        'eventTopic': eventHeaders.eventTopic(),
        'publisher': eventHeaders.publisher(),
        'licensePlate': eventHeaders.licensePlate(),
        'localizationCode': eventHeaders.localizationCode(),
        'ownerId': eventHeaders.ownerId(),
        'userId': eventHeaders.userId(),
        'userEmail': eventHeaders.userEmail(),
        'agentId': eventHeaders.agentId(),
        'onBehalfOfUserEmail': eventHeaders.onBehalfOfUserEmail(),
        'networkNodeId': eventHeaders.networkNodeId(),
        'appName': eventHeaders.appName(),
        'dataSpace': eventHeaders.dataSpace(),
        'processNetworkId': eventHeaders.processNetworkId(),
        'partnerNetworkNodeId': eventHeaders.partnerNetworkNodeId(),
        'businessObjectTypeId': eventHeaders.businessObjectTypeId(),
        'subscriptionTopicName': eventHeaders.subscriptionTopicName(),
        'contextualOwner': eventHeaders.contextualOwner()
    };
}

/**
 * Retrieve and return the collection of Company Memberships.
 *
 * @param {*} context - DNP context
 * @param {*} event - Event data
 */
function getCompanyMemberships(context, event) {
    const eventHeaders = context.headers().event();

    const companyMemberships = eventHeaders.companyMemberships();
    const size = companyMemberships.size();
    console.log('Company Memberships Length: ' + size);

    const membership1 = companyMemberships.get(0);
    const networkNodeId1 = membership1.networkNodeId();
    console.log('Company Membership 1 Network Node ID: ' + networkNodeId1);

    return {
        'size': size,
        'networkNodeId1': networkNodeId1
    };
}

/**
 * Retrieve and return the collection of Application Memberships.
 *
 * @param {*} context - DNP context
 * @param {*} event - Event data
 */
function getApplicationMemberships(context, event) {
    const eventHeaders = context.headers().event();

    const appMemberships = eventHeaders.applicationMemberships();
    const size = appMemberships.size();
    console.log('App Memberships Length: ' + size);

    const membership1 = appMemberships.get(0);
    const appName1 = membership1.applicationName();
    console.log('App Membership 1 Name: ' + appName1);

    const roles = membership1.roles();
    const role1 = roles.get(0);
    const role2 = roles.get(1);
    const rolesSize = roles.size();
    const roleId1 = role1.id();
    const roleId2 = role2.id();
    console.log('Roles Length: ' + rolesSize);
    console.log('App Membership 1 Role 1 ID: ' + roleId1);
    console.log('App Membership 1 Role 2 ID: ' + roleId2);

    const permissions = role1.permissions();
    const permission1 = permissions.get(0);
    const permissionsSize = permissions.size();
    const permissionName1 = permission1.permissionName();
    console.log('Permissions Length: ' + permissionsSize);
    console.log('App Membership 1 Role 1 Permission Name: ' + permissionName1);

    return {
        'size': size,
        'name': appName1,
        'membership1NetworkNodeId': membership1.networkNodeId(),
        'rolesSize': rolesSize,
        'roleId1': roleId1,
        'roleId2': roleId2,
        'permissionsSize': permissionsSize,
        'permissionName': permissionName1,
        'membership1PartnerNetworkNodeId1': membership1.partnerNetworkNodeIds().get(0)
    };
}

/**
 * Retrieve and return the collection of Process Network Memberships.
 *
 * @param {*} context - DNP context
 * @param {*} event - Event data
 */
function getProcessNetworkMemberships(context, event) {
    const eventHeaders = context.headers().event();

    const processNetworkMemberships = eventHeaders.processNetworkMemberships();
    const size = processNetworkMemberships.size();
    console.log('PN Memberships Length: ' + size);

    const membership1 = processNetworkMemberships.get(0);
    const processNetworkName1 = membership1.processNetworkName();
    console.log('PN Membership 1 Name: ' + processNetworkName1);

    const roles = membership1.roles();
    const role1 = roles.get(0);
    const role2 = roles.get(1);
    const rolesSize = roles.size();
    const roleId1 = role1.id();
    const roleId2 = role2.id();
    console.log('Roles Length: ' + rolesSize);
    console.log('PN Membership 1 Role 1 ID: ' + roleId1);
    console.log('PN Membership 1 Role 2 ID: ' + roleId2);

    const permissions = role1.permissions();
    const permission1 = permissions.get(0);
    const permissionsSize = permissions.size();
    const permissionName1 = permission1.permissionName();
    console.log('Permissions Length: ' + permissionsSize);
    console.log('PN Membership 1 Role 1 Permission Name: ' + permissionName1);

    return {
        'size': size,
        'name': processNetworkName1,
        'membership1NetworkNodeId': membership1.networkNodeId(),
        'rolesSize': rolesSize,
        'roleId1': roleId1,
        'roleId2': roleId2,
        'permissionsSize': permissionsSize,
        'permissionName': permissionName1,
        'membership1PartnerNetworkNodeId1': membership1.partnerNetworkNodeIds().get(0)
    };
}

/**
 * Retrieve and return the Call Stack.
 *
 * @param {*} context - DNP context
 * @param {*} event - Event data
 */
function getCallStack(context, event) {
    const eventHeaders = context.headers().event();

    const callStack = eventHeaders.stack();
    const size = callStack.size();
    console.log('Call Stack Length: ' + size);

    const callStackEntry1 = callStack.get(0);
    const appName = callStackEntry1.appName();
    const eventTopic = callStackEntry1.eventTopic();
    const type = callStackEntry1.type();
    console.log('Stack Entry App Name: ' + appName);
    console.log('Stack Entry Event Topic: ' + eventTopic);
    console.log('Stack Entry Type: ' + type);

    return {
        'size': size,
        'appName': appName,
        'eventTopic': eventTopic,
        'type': type
    };
}
