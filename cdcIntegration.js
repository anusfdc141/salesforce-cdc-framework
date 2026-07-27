require('dotenv').config();
const jsforce = require('jsforce');
// =====================================================
// CLIENT CREDENTIALS AUTHENTICATION
// =====================================================
async function getOrgConnection(clientId, clientSecret, loginUrl) {
    const tokenResponse = await fetch(
        `${loginUrl}/services/oauth2/token`,
        {
            method: 'POST',
            headers: {
                'Content-Type':
                    'application/x-www-form-urlencoded'
            },
            body: new URLSearchParams({
                grant_type: 'client_credentials',
                client_id: clientId,
                client_secret: clientSecret
            })
        }
    );
    const tokenData = await tokenResponse.json();
    if (!tokenResponse.ok) {
        throw new Error(
            `OAuth Error: ${JSON.stringify(tokenData)}`
        );
    }
    return new jsforce.Connection({
        instanceUrl: tokenData.instance_url,
        accessToken: tokenData.access_token
    });
}
async function deleteWithRetry(conn, objectName, ids) {
    const maxRetries = 3;
    for (let attempt = 1; attempt <= maxRetries; attempt++) {
        const result = await conn
            .sobject(objectName)
            .destroy(ids);
        const hasLockError = result.some(r =>
            !r.success &&
            r.errors.some(e => e.statusCode === 'UNABLE_TO_LOCK_ROW')
        );
        if (!hasLockError) {
            return result;
        }
        console.log(
            `Row locked. Retry ${attempt}/${maxRetries}`
        );
        await new Promise(resolve =>
            setTimeout(resolve, attempt * 1000)
        );
    }
    throw new Error(
        'Maximum retries exceeded.'
    );
}

// =====================================================
// START INTEGRATION
// =====================================================
async function startIntegration() {
    try {
        // -----------------------------------------
        // CONNECT TO SOURCE ORG
        // -----------------------------------------
        const sourceConn = await getOrgConnection(
            process.env.SOURCE_CLIENT_ID,
            process.env.SOURCE_CLIENT_SECRET,
            process.env.SOURCE_LOGIN_URL
        );
        console.log(
            'Source Org Connected Successfully'
        );

        // -----------------------------------------
        // CONNECT TO TARGET ORG
        // -----------------------------------------
        const targetConn = await getOrgConnection(
            process.env.TARGET_CLIENT_ID,
            process.env.TARGET_CLIENT_SECRET,
            process.env.TARGET_LOGIN_URL
        );
        console.log(
            'Target Org Connected Successfully'
        );

        // -----------------------------------------
        // TEST CONNECTIONS
        // -----------------------------------------
        console.log("Testing Source identity...");

try {
    const sourceUser = await sourceConn.identity();
    console.log("Source OK:", sourceUser.username);
} catch (e) {
    console.error("SOURCE FAILED:", e);
}

console.log("Testing Target identity...");

try {
    const result = await targetConn.query("SELECT Id, Name FROM User LIMIT 1");
    console.log(result);

} catch (e) {
    console.error("TARGET FAILED:", e);
}

        // =================================================
        // CDC CHANNEL
        // =================================================
        const channel =
            '/data/AccountChangeEvent';

        console.log(
            'Listening for Account changes from SourceOrg...'
        );

        // =================================================
        // SUBSCRIBE TO CDC
        // =================================================
        sourceConn.streaming
            .topic(channel)
            .subscribe(async (message) => {
                try {
                    console.log(
                        '\nCDC EVENT RECEIVED'
                    );

                    const header =
                        message.payload.ChangeEventHeader;

                    const sourceAccountIds =
    header.recordIds;
console.log(
    'Source Account IDs:',
    sourceAccountIds
);

                    const changeType =
                        header.changeType;

                    const changedFields =
                        header.changedFields || [];

                    console.log(
                        'Change Type:',
                        changeType
                    );

                    console.log(
                        'Changed Fields:',
                        changedFields
                    );
                    // =====================================
// HANDLE BULK ACCOUNT DELETE
// =====================================
if (changeType === 'DELETE') {
    console.log('Account DELETE event received');
    const formattedDeleteIds = sourceAccountIds
        .map(id => `'${id}'`)
        .join(',');
    const targetAccounts = await targetConn.query(
        `SELECT Id, Source_Account_Id__c
         FROM Account
         WHERE Source_Account_Id__c
         IN (${formattedDeleteIds})`
    );
    if (targetAccounts.totalSize === 0) {
        console.log(
            'Corresponding Accounts not found in Target Org.'
        );
        return;
    }
    const targetAccountIds =
        targetAccounts.records.map(account => account.Id);
    console.log(
        'Target Accounts to DELETE:',
        targetAccountIds
    );
    const deleteResults = await deleteWithRetry(
    targetConn,
    'Account',
    targetAccountIds
);
console.log(
    'Delete Result:',
    JSON.stringify(deleteResults, null, 2)
);
console.log(
    'Bulk Account DELETE completed:',
    deleteResults.length
);
    return;
}
// =====================================
// HANDLE BULK ACCOUNT UNDELETE
// =====================================
if (changeType === 'UNDELETE') {
    console.log('Account UNDELETE event received');
    const formattedUndeleteIds = sourceAccountIds
        .map(id => `'${id}'`)
        .join(',');
    const deletedTargetAccounts =
        await targetConn.request({
            method: 'GET',
            url:
                `/services/data/v65.0/queryAll/?q=` +
                encodeURIComponent(
                    `SELECT Id, Source_Account_Id__c
                     FROM Account
                     WHERE Source_Account_Id__c
                     IN (${formattedUndeleteIds})`
                )
        });
    if (deletedTargetAccounts.totalSize === 0) {
        console.log(
            'Corresponding deleted Accounts not found in Target Org.'
        );
        return;
    }
    const targetAccountIds =
        deletedTargetAccounts.records.map(
            account => account.Id
        );
    console.log(
        'Target Accounts to UNDELETE:',
        targetAccountIds
    );
    const undeleteResults =
        await targetConn.soap.undelete(
            targetAccountIds
        );
    console.log(
        'Bulk Account UNDELETE completed:',
        undeleteResults.length
    );
    return;
}
                    // =====================================
                    // GET ACCOUNT METADATA
                    // =====================================
                    const sourceDescribe =
                        await sourceConn
                            .sobject('Account')
                            .describe();

                    const targetDescribe =
                        await targetConn
                            .sobject('Account')
                            .describe();

                    // =====================================
                    // FIND COMMON FIELDS
                    // =====================================
                    const sourceFieldNames =
                        new Set(
                            sourceDescribe.fields.map(
                                field => field.name
                            )
                        );

                    const targetCreateableFields =
                        targetDescribe.fields
                            .filter(
                                field => field.createable
                            )
                            .map(
                                field => field.name
                            );

                    const targetUpdateableFields =
                        targetDescribe.fields
                            .filter(
                                field => field.updateable
                            )
                            .map(
                                field => field.name
                            );

                    // =====================================
                    // CREATE / UPDATE FIELD LOGIC
                    // =====================================
                    let fieldsToSync = [];

                    if (changeType === 'CREATE') {

                        fieldsToSync =
                            targetCreateableFields.filter(
                                field =>
                                    sourceFieldNames.has(field)
                            );

                    } else if (
                        changeType === 'UPDATE'
                    ) {

                        fieldsToSync =
                            changedFields.filter(
                                field =>
                                    targetUpdateableFields
                                        .includes(field)
                                    &&
                                    sourceFieldNames
                                        .has(field)
                            );

                    } else {

                        console.log(
                            'Change Type not handled:',
                            changeType
                        );

                        return;
                    }

                    // =====================================
                    // IGNORE SPECIAL FIELDS
                    // =====================================
                    const ignoredFields = [
                        'Id',
                        'OwnerId',
                        'RecordTypeId',
                        'CreatedById',
                        'CreatedDate',
                        'LastModifiedById',
                        'LastModifiedDate',
                        'SystemModstamp',
                        'IsDeleted',
                        // Important:
                        // Target-only External ID field
                        'Source_Account_Id__c'
                    ];

                    fieldsToSync =
                        fieldsToSync.filter(
                            field =>
                                !ignoredFields.includes(field)
                        );

                    // =====================================
                    // QUERY SOURCE ACCOUNT
                    // =====================================
                    const fieldsToQuery = [
                        'Id',
                        'Name',
                        'ParentId',
                        'CreatedBy.FirstName',
                        'CreatedBy.LastName',
                        'CreatedDate',
                        ...fieldsToSync
                    ];

                    const uniqueFields = [
                        ...new Set(fieldsToQuery)
                    ];

                    const formattedAccountIds =
    sourceAccountIds
        .map(id => `'${id}'`)
        .join(',');
const sourceResult = await sourceConn.query(
    `SELECT ${uniqueFields.join(', ')}
     FROM Account
     WHERE Id IN (${formattedAccountIds})`
);

                    if (
                        sourceResult.totalSize === 0
                    ) {
                        console.log(
                            'Source Account not found.'
                        );
                        return;
                    }
                    const targetAccountResult = await targetConn.query(
    `SELECT Id, Source_Account_Id__c
     FROM Account
     WHERE Source_Account_Id__c
     IN (${formattedAccountIds})`
);
const targetAccountMap = new Map();
targetAccountResult.records.forEach(account => {
    targetAccountMap.set(
        account.Source_Account_Id__c,
        account.Id
    );
});
console.log(
    'Existing Target Accounts:',
    targetAccountMap.size
);
    
           const accountsToCreate = [];
const accountsToUpdate = [];
                    for (const sourceAccount of sourceResult.records) {
    const sourceAccountId = sourceAccount.Id;
    console.log(
        'Processing Account:',
        sourceAccountId,
        sourceAccount.Name
    );

                    

                    console.log(
                        'Source Account:',
                        sourceAccount.Name
                    );

                    // =====================================
                    // AUDIT FIELD USER MAPPING
                    // =====================================
                    const sourceCreatorFirstName =
                        sourceAccount
                            .CreatedBy
                            .FirstName;

                    const sourceCreatorLastName =
                        sourceAccount
                            .CreatedBy
                            .LastName;

                    console.log(
                        'Source Created By:',
                        sourceCreatorFirstName,
                        sourceCreatorLastName
                    );

                    const escapedFirstName =
                        sourceCreatorFirstName
                            .replace(/'/g, "\\'");

                    const escapedLastName =
                        sourceCreatorLastName
                            .replace(/'/g, "\\'");

                    const targetUserResult =
                        await targetConn.query(
                            `SELECT Id,
                                    FirstName,
                                    LastName
                             FROM User
                             WHERE FirstName =
                             '${escapedFirstName}'
                             AND LastName =
                             '${escapedLastName}'
                             LIMIT 1`
                        );

                    let targetCreatedById;
if (targetUserResult.totalSize === 0) {
    console.log(
        'Corresponding user not found in Target Org.'
    );
    console.log(
        'Using Target Integration User instead.'
    );
    const targetIdentity = await targetConn.identity();
    targetCreatedById = targetIdentity.user_id;
} else {
    targetCreatedById =
        targetUserResult.records[0].Id;
    console.log(
        'Matching Target User Found:',
        targetCreatedById
    );
}


                    // =====================================
                    // BUILD FIELD DATA
                    // =====================================
                    const fieldsData = {};

                    fieldsToSync.forEach(field => {

                        const value =
                            sourceAccount[field];

                        if (
                            value !== null
                            &&
                            value !== undefined
                        ) {

                            fieldsData[field] =
                                value;
                        }
                    });
                    // =====================================
// MAP PARENT ACCOUNT
// =====================================
if (sourceAccount.ParentId) {
    const parentResult = await targetConn.query(
        `SELECT Id
         FROM Account
         WHERE Source_Account_Id__c =
         '${sourceAccount.ParentId}'
         LIMIT 1`
    );
    if (parentResult.totalSize > 0) {
        fieldsData.ParentId =
            parentResult.records[0].Id;
        console.log(
            'Mapped Parent Account:',
            fieldsData.ParentId
        );
    } else {
        console.log(
            'Parent Account not found in Target Org.'
        );
        delete fieldsData.ParentId;
    }
}

                    console.log(
                        'Fields Being Synced:',
                        fieldsData
                    );

                    // =====================================
                    // FIND TARGET ACCOUNT USING EXTERNAL ID
                    // =====================================
                    

                    // =====================================
                    // UPDATE EXISTING ACCOUNT
                    // =====================================
                   if (targetAccountMap.has(sourceAccountId)) {

                        const targetAccountId =
    targetAccountMap.get(sourceAccountId);

                        accountsToUpdate.push({
    Id: targetAccountId,
    ...fieldsData
});
console.log(
    'Account added to UPDATE batch:',
    sourceAccountId
);

                        console.log(
                            'Updated Fields:',
                            fieldsData
                        );
                    }

                    // =====================================
                    // CREATE NEW ACCOUNT
                    // =====================================
                    else {

                       accountsToCreate.push({
    ...fieldsData,
    Source_Account_Id__c:
        sourceAccountId,
    
});
console.log(
    'Account added to CREATE batch:',
    sourceAccountId
);

                        console.log(
                            'Account CREATED in Target Org'
                        );

                        console.log(
                            'Created Fields:',
                            fieldsData
                        );

                        console.log(
                            'Created By mapped to:',
                            targetCreatedById
                        );

                        console.log(
                            'Created Date copied:',
                            sourceAccount
                                .CreatedDate
                        );
                    }
                }
                // BULK CREATE
if (accountsToCreate.length > 0) {
    const createResults = await targetConn
        .sobject('Account')
        .create(accountsToCreate);
        console.log(
    JSON.stringify(createResults, null, 2)
);
    console.log(
        'Bulk Account CREATE completed:',
        createResults.length
    );
}

// BULK UPDATE
if (accountsToUpdate.length > 0) {
    const updateResults = await targetConn
        .sobject('Account')
        .update(accountsToUpdate);
    console.log(
        'Bulk Account UPDATE completed:',
        updateResults.length
    );
}
} catch (error) {
    console.error('========== ERROR ==========');
    console.error(error);
    console.error(error.stack);
    console.error('===========================');
}
            });
        
            // =====================================================
// CONTACT CDC SUBSCRIBER
// =====================================================
const contactChannel = '/data/ContactChangeEvent';
console.log('Listening for Contact changes from SourceOrg...');
sourceConn.streaming
    .topic(contactChannel)
    .subscribe(async (message) => {
        try {
            console.log('\nCONTACT CDC EVENT RECEIVED');
            const header = message.payload.ChangeEventHeader;
            const sourceContactId = header.recordIds[0];
            const changeType = header.changeType;
            console.log('Contact Change Type:', changeType);
            console.log('Source Contact Id:', sourceContactId);
// ==========================================
// HANDLE CONTACT DELETE
// ==========================================
if (changeType === 'DELETE') {
    console.log('Contact DELETE event received');
    const targetContactResult = await targetConn.query(
        `SELECT Id
         FROM Contact
         WHERE Source_Contact_Id__c = '${sourceContactId}'
         LIMIT 1`
    );
    if (targetContactResult.totalSize === 0) {
        console.log(
            'Corresponding Contact not found in Target Org.'
        );
        return;
    }
    const targetContactId =
        targetContactResult.records[0].Id;
    await targetConn
        .sobject('Contact')
        .destroy(targetContactId);
    console.log(
        'Contact DELETED in Target Org'
    );
    return;
}

// ==========================================
// HANDLE CONTACT UNDELETE
// ==========================================
if (changeType === 'UNDELETE') {
    console.log('Contact UNDELETE event received');
    const query = `
        SELECT Id, IsDeleted
        FROM Contact
        WHERE Source_Contact_Id__c = '${sourceContactId}'
    `;
    const queryResult = await targetConn.request({
        method: 'GET',
        url:
            `/services/data/v65.0/queryAll/?q=${encodeURIComponent(query)}`
    });
    if (queryResult.totalSize === 0) {
        console.log(
            'Deleted Contact not found in Target Org.'
        );
        return;
    }
    const targetContactId =
        queryResult.records[0].Id;
    console.log(
        'Deleted Target Contact Found:',
        targetContactId
    );
    // Restore the SAME Contact
    await targetConn.soap.undelete([
        targetContactId
    ]);
    console.log(
        'Same Contact UNDELETED in Target Org'
    );
    return;
}
            // For now handle CREATE and UPDATE
            if (
                changeType !== 'CREATE' &&
                changeType !== 'UPDATE'
            ) {
                console.log(
                    'Contact Change Type not handled:',
                    changeType
                );
                return;
            }
            // Query Contact from Source Org
            const sourceContactResult = await sourceConn.query(
                `SELECT Id,
                        FirstName,
                        LastName,
                        Email,
                        Phone,
                        Title,
                        AccountId
                        
                 FROM Contact
                 WHERE Id = '${sourceContactId}'
                 LIMIT 1`
            );
            if (sourceContactResult.totalSize === 0) {
                console.log('Source Contact not found.');
                return;
            }
            const sourceContact =
                sourceContactResult.records[0];
            
            // ==========================================
            // FIND CORRESPONDING ACCOUNT IN TARGET ORG
            // ==========================================
            let targetAccountId = null;
            if (sourceContact.AccountId) {
                const targetAccountResult =
                    await targetConn.query(
                        `SELECT Id
                         FROM Account
                         WHERE Source_Account_Id__c =
                         '${sourceContact.AccountId}'
                         LIMIT 1`
                    );
                if (targetAccountResult.totalSize === 0) {
                    console.log(
                        'Corresponding Account not found in Target Org.'
                    );
                    return;
                }
                targetAccountId =
                    targetAccountResult.records[0].Id;
                console.log(
                    'Matching Target Account Found:',
                    targetAccountId
                );
            }
            // ==========================================
            // BUILD CONTACT DATA
            // ==========================================
            const contactData = {
                FirstName: sourceContact.FirstName,
                LastName: sourceContact.LastName,
                Email: sourceContact.Email,
                Phone: sourceContact.Phone,
                Title: sourceContact.Title,
                AccountId: targetAccountId
            };
            // ==========================================
            // FIND CONTACT IN TARGET ORG
            // ==========================================
            const targetContactResult =
                await targetConn.query(
                    `SELECT Id
                     FROM Contact
                     WHERE Source_Contact_Id__c =
                     '${sourceContactId}'
                     LIMIT 1`
                );
            // ==========================================
            // UPDATE CONTACT
            // ==========================================
            if (targetContactResult.totalSize > 0) {
                const targetContactId =
                    targetContactResult.records[0].Id;
                await targetConn
                    .sobject('Contact')
                    .update({
                        Id: targetContactId,
                        ...contactData
                    });
                console.log(
                    'Contact UPDATED in Target Org'
                );
            }
            // ==========================================
            // CREATE CONTACT
            // ==========================================
            else {
                await targetConn
                    .sobject('Contact')
                    .create({
                        ...contactData,
                        Source_Contact_Id__c:
                            sourceContactId
                    });
                console.log(
                    'Contact CREATED in Target Org'
                );
            }
        } catch (error) {
            console.error(
                'Contact Integration Error:',
                error.message
            );
        }
    });
    
    } catch (error) {

        console.error(
            'STARTUP ERROR:',
            error.message
        );
    }
}

// =====================================================
// RUN APPLICATION
// =====================================================
startIntegration();