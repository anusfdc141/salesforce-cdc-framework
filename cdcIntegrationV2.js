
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
// OBJECT CONFIGURATION
// =====================================================
const OBJECTS = [
    {
        objectName: 'Account',
        externalId: 'Source_Account_Id__c'
    },
    {
        objectName: 'Contact',
        externalId: 'Source_Contact_Id__c'
    },
    {
        objectName: 'Lead',
        externalId: 'Source_Lead_Id__c'
    },
     {
        objectName: 'Employee__c',
        externalId: 'Source_Employee_Id__c'
    }
];
// =====================================================
// HANDLE DELETE
// =====================================================

async function handleDelete(
    targetConn,
    config,
    recordIds
)
 {
    const objectName = config.objectName;
const externalId = config.externalId;
    console.log(`${objectName} DELETE event received`);
    const formattedIds = recordIds
        .map(id => `'${id}'`)
        .join(',');
    const result = await targetConn.query(
        `SELECT Id, ${externalId}
         FROM ${objectName}
         WHERE ${externalId}
         IN (${formattedIds})`
    );
    if (result.totalSize === 0) {
        console.log(
            `No matching ${objectName} records found.`
        );
        return;
    }
    const targetIds =
        result.records.map(r => r.Id);
    console.log(
        `Target ${objectName} IDs:`,
        targetIds
    );
    const deleteResults =
    await deleteWithRetry(
        targetConn,
        objectName,
        targetIds
    );
console.log(
    'Delete Result:',
    JSON.stringify(deleteResults, null, 2)
);
console.log(
    `Bulk ${objectName} DELETE completed:`,
    deleteResults.length
);
}
// =====================================================
// HANDLE UNDELETE
// =====================================================

async function handleUndelete(
    targetConn,
    config,
    recordIds
)
{
    const objectName = config.objectName;
const externalId = config.externalId;
    console.log(`${objectName} UNDELETE event received`);
    const formattedIds = recordIds
        .map(id => `'${id}'`)
        .join(',');
    const result =
        await targetConn.request({
            method: 'GET',
            url:
                `/services/data/v65.0/queryAll/?q=` +
                encodeURIComponent(
                    `SELECT Id, ${externalId}
                     FROM ${objectName}
                     WHERE ${externalId}
                     IN (${formattedIds})`
                )
        });
    if (result.totalSize === 0) {
        console.log(
            `No deleted ${objectName} records found.`
        );
        return;
    }
    const targetIds =
        result.records.map(r => r.Id);
    console.log(
        `Target ${objectName} IDs:`,
        targetIds
    );
    const undeleteResults =
        await targetConn.soap.undelete(
            targetIds
        );
    console.log(
        `Bulk ${objectName} UNDELETE completed:`,
        undeleteResults.length
    );
}
// =====================================================
// GET OBJECT METADATA
// =====================================================
async function getObjectMetadata(
    sourceConn,
    targetConn,
    objectName
) {
    const sourceDescribe =
        await sourceConn
            .sobject(objectName)
            .describe();
    const targetDescribe =
        await targetConn
            .sobject(objectName)
            .describe();
    const sourceFieldNames =
        new Set(
            sourceDescribe.fields.map(
                field => field.name
            )
        );
    const targetCreateableFields =
        targetDescribe.fields
            .filter(field => field.createable)
            .map(field => field.name);
    const targetUpdateableFields =
        targetDescribe.fields
            .filter(field => field.updateable)
            .map(field => field.name);
    return {
        sourceFieldNames,
        targetCreateableFields,
        targetUpdateableFields
    };
}
// =====================================================
// GET FIELDS TO SYNC
// =====================================================
function getFieldsToSync(
    changeType,
    changedFields,
    metadata
) {
    let fieldsToSync = [];
    if (changeType === 'CREATE') {
        fieldsToSync =
            metadata.targetCreateableFields.filter(
                field =>
                    metadata.sourceFieldNames.has(field)
            );
    }
    else if (changeType === 'UPDATE') {

    const normalizedFields = changedFields.map(field => {

        if (field === 'Name.FirstName') return 'FirstName';
        if (field === 'Name.LastName') return 'LastName';
        if (field === 'Name.MiddleName') return 'MiddleName';
        if (field === 'Name.Suffix') return 'Suffix';

        return field;
    });

    fieldsToSync =
        normalizedFields.filter(
            field =>
                metadata.targetUpdateableFields.includes(field) &&
                metadata.sourceFieldNames.has(field)
        );
}
    return fieldsToSync;
}
// =====================================================
// GET LOOKUP FIELDS
// =====================================================
function getLookupFields(objectName) {
    const lookupFields = {
        Account: ['ParentId'],
        Contact: ['AccountId']
    };
    return lookupFields[objectName] || [];
}
// =====================================================
// GET SOURCE RECORDS
// =====================================================
async function getSourceRecords(
    sourceConn,
    config,
    recordIds,
    fieldsToSync
) {
    const objectName = config.objectName;
    const fieldsToQuery = [
        'Id',
        'Name',
        'CreatedBy.FirstName',
        'CreatedBy.LastName',
        'CreatedDate',
        ...fieldsToSync
    ];
    fieldsToQuery.push(
    ...getLookupFields(objectName)
);
    const uniqueFields = [
        ...new Set(fieldsToQuery)
    ];
    const formattedIds =
        recordIds
            .map(id => `'${id}'`)
            .join(',');
    const result =
        await sourceConn.query(
            `SELECT ${uniqueFields.join(', ')}
             FROM ${objectName}
             WHERE Id IN (${formattedIds})`
        );
    return result.records;
}
// =====================================================
// BUILD FIELD DATA
// =====================================================
function buildFieldData(sourceRecord, fieldsToSync) {

    const fieldsData = {};

    fieldsToSync.forEach(field => {

        fieldsData[field] = sourceRecord[field];

    });

    return fieldsData;
}
// =====================================================
// GET LOOKUP CONFIG
// =====================================================
function getLookupConfig(objectName) {
    const lookupConfig = {
        Account: {
            lookupField: 'ParentId',
            targetObject: 'Account',
            targetExternalId: 'Source_Account_Id__c'
        },
        Contact: {
            lookupField: 'AccountId',
            targetObject: 'Account',
            targetExternalId: 'Source_Account_Id__c'
        }
    };
    return lookupConfig[objectName];
}
// =====================================================
// MAP LOOKUP FIELDS
// =====================================================
async function mapLookupFields(
    targetConn,
    objectName,
    sourceRecord,
    fieldsData
) {
    const config =
        getLookupConfig(objectName);
    if (!config) {
    return;
}

if (sourceRecord[config.lookupField] == null) {
    fieldsData[config.lookupField] = null;
    return;
}
    const result =
        await targetConn.query(
            `SELECT Id
             FROM ${config.targetObject}
             WHERE ${config.targetExternalId} =
             '${sourceRecord[config.lookupField]}'
             LIMIT 1`
        );
    if (result.totalSize > 0) {
        fieldsData[config.lookupField] =
            result.records[0].Id;
        console.log(
            `Mapped ${config.lookupField}:`,
            fieldsData[config.lookupField]
        );
    } else {
        console.log(
            `${config.lookupField} not found.`
        );
        delete fieldsData[config.lookupField];
    }
}
// =====================================================
// GET EXISTING TARGET RECORDS
// =====================================================
async function getExistingTargetRecords(
    targetConn,
    config,
    recordIds
) {
    const objectName = config.objectName;
const externalId = config.externalId;
    const formattedIds =
        recordIds
            .map(id => `'${id}'`)
            .join(',');
    const result =
        await targetConn.query(
            `SELECT Id, ${externalId}
             FROM ${objectName}
             WHERE ${externalId}
             IN (${formattedIds})`
        );
    const targetMap = new Map();
    result.records.forEach(record => {
        targetMap.set(
            record[externalId],
            record.Id
        );
    });
    return targetMap;
}
// =====================================================
// BULK SAVE
// =====================================================
async function bulkSave(
    targetConn,
    config,
    recordsToCreate,
    recordsToUpdate
) {
    const objectName = config.objectName;
    // -------------------------
    // BULK CREATE
    // -------------------------
    if (recordsToCreate.length > 0) {
       if (recordsToCreate.length > 0) {

    const createResults =
        await targetConn
            .sobject(objectName)
            .create(recordsToCreate);

    console.log(
        "CREATE RESULTS:",
        JSON.stringify(createResults, null, 2)
    );

    createResults.forEach((r, index) => {

        if (r.success) {

            console.log(
                "Created Successfully:",
                r.id
            );

        } else {

            console.log(
                "CREATE FAILED:"
            );

            console.log(
                r.errors
            );
        }

    });

}
    }
    // -------------------------
    // BULK UPDATE
    // -------------------------
    if (recordsToUpdate.length > 0) {
        const updateResults =
            await targetConn
                .sobject(objectName)
                .update(recordsToUpdate);
        console.log(
            `Bulk ${objectName} UPDATE completed:`,
            updateResults.length
        );
    }
}
// =====================================================
// PROCESS CREATE / UPDATE
// =====================================================
async function processCreateUpdate(
    sourceConn,
    targetConn,
    config,
    header
) {
    const objectName =
        config.objectName;
    const externalId =
        config.externalId;
    const recordIds =
        header.recordIds;
    const changeType =
        header.changeType;
    const changedFields =
        header.changedFields || [];
    const metadata =
    await getObjectMetadata(
        sourceConn,
        targetConn,
        objectName
    );
const fieldsToSync =
    getFieldsToSync(
        changeType,
        changedFields,
        metadata
    );
    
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
    externalId
];
const filteredFieldsToSync =
    fieldsToSync.filter(
        field =>
            !ignoredFields.includes(field)
    );
const sourceRecords =
    await getSourceRecords(
    sourceConn,
    config,
    recordIds,
    filteredFieldsToSync
);
if (sourceRecords.length === 0) {
    console.log(
        `${objectName} records not found.`
    );
    return;
}
const targetRecordMap =
    await getExistingTargetRecords(
        targetConn,
        config,
        recordIds
    );
const recordsToCreate = [];
const recordsToUpdate = [];
for (const sourceRecord of sourceRecords) {
    const sourceRecordId = sourceRecord.Id;
    console.log(
        `Processing ${objectName}:`,
        sourceRecordId
    );
    const fieldsData =
        buildFieldData(
            sourceRecord,
            filteredFieldsToSync
        );
    await mapLookupFields(
    targetConn,
    objectName,
    sourceRecord,
    fieldsData
);
    console.log(
        'Fields Being Synced:',
        fieldsData
    );
    if (targetRecordMap.has(sourceRecordId)) {
        recordsToUpdate.push({
            Id: targetRecordMap.get(sourceRecordId),
            ...fieldsData
        });
    } else {
        recordsToCreate.push({
            ...fieldsData,
            [externalId]: sourceRecordId
        });
    }
}
await bulkSave(
    targetConn,
    config,
    recordsToCreate,
    recordsToUpdate
);
}
// =====================================================
// GENERIC CDC SUBSCRIBER
// =====================================================
async function subscribeToObject(
    sourceConn,
    targetConn,
    config
) {
    const objectName = config.objectName;
    const channel =
        `/data/${objectName.replace('__c', '__')}ChangeEvent`;
    console.log(
        `Listening for ${objectName} changes from SourceOrg...`
    );
    sourceConn.streaming
    .topic(channel)
    .subscribe(async (message) => {
        try {
            console.log(
                `\n${objectName} CDC EVENT RECEIVED`
            );
            const header =
                message.payload.ChangeEventHeader;
                console.log("==============================");
console.log("Object:", objectName);
console.log("Change Type:", header.changeType);
console.log("Record Id:", header.recordIds[0]);
console.log("Commit Number:", header.commitNumber);
console.log("Sequence Number:", header.sequenceNumber);
console.log("Transaction Key:", header.transactionKey);
console.log("==============================");
            const recordIds =
                header.recordIds;
            const changeType =
                header.changeType;
            const changedFields =
                header.changedFields || [];
            if (changeType === 'DELETE') {
    await handleDelete(
        targetConn,
        config,
        recordIds
    );
    return;
}
if (changeType === 'UNDELETE') {
    await handleUndelete(
    targetConn,
    config,
    recordIds
);
    return;
}
            console.log(
                'Record IDs:',
                recordIds
            );
            console.log(
                'Change Type:',
                changeType
            );
            console.log(
                'Changed Fields:',
                changedFields
            );
            await processCreateUpdate(
    sourceConn,
    targetConn,
    config,
    header
);
        } catch (error) {
            console.error(error);
        }
    });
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
for (const obj of OBJECTS) {
    await subscribeToObject(
        sourceConn,
        targetConn,
        obj
    );
}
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
