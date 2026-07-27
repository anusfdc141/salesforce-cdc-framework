const jsforce = require('jsforce');
const { execSync } = require('child_process');

function getOrgConnection(alias) {
    const orgInfo = JSON.parse(
        execSync(`sf org display --target-org ${alias} --json`, {
            encoding: 'utf8',
            env: {
                ...process.env,
                SF_TEMP_SHOW_SECRETS: 'true'
            }
        })
    );

    return new jsforce.Connection({
        instanceUrl: orgInfo.result.instanceUrl,
        accessToken: orgInfo.result.accessToken
    });
}

const sourceConn = getOrgConnection('SourceOrg');

async function createAccounts() {
    try {
        const accounts = [];

        for (let i = 1; i <= 900; i++) {
            accounts.push({
                Name: `CDC Bulk Test Account ${i}`,
                Phone: `900000${String(i).padStart(4, '0')}`
            });
        }

        console.log('Creating 900 Accounts in Source Org...');

        const results = await sourceConn
            .sobject('Account')
            .create(accounts);

        const successCount = results.filter(
            result => result.success
        ).length;

        const failureCount = results.filter(
            result => !result.success
        ).length;

        console.log('Creation Completed');
        console.log('Successfully Created:', successCount);
        console.log('Failed:', failureCount);

    } catch (error) {
        console.error('Error:', error.message);
    }
}

createAccounts();