// Phase 1 foundation: resource group, core services and access permissions.
targetScope = 'subscription'

@description('Azure region for all resources')
param location string = 'northeurope'
param workload string = 'fraud'
param env string = 'dev'
param regionCode string = 'neu'

@description('Owner tag value')
param owner string

@description('Object ID of the person deploying; gets data and Key Vault access')
param myPrincipalId string

@description('Create the Event Hubs resources for the streaming demo')
param deployStreaming bool = false

@description('Object ID of the AzureDatabricks first-party app, used by the Key Vault-backed secret scope')
param databricksAppPrincipalId string = ''

@description('Email address for pipeline alerts (supplied at deploy time)')
param alertEmail string

// Short, stable suffix so globally unique names (storage, Key Vault) don't clash
var suffix = take(uniqueString(subscription().id, workload, env), 4)
var tags = {
  project: 'fraud-analytics'
  env: env
  owner: owner
  costcenter: 'portfolio'
}
var containers = [
  'landing'
  'bronze'
  'silver'
  'gold'
  'uc-root'
]

// Built-in Azure role IDs (the same in every subscription)
var roles = {
  storageBlobDataContributor: 'ba92f5b4-2d11-453d-a403-e96b0029c9fe'
  keyVaultAdministrator: '00482a5a-887f-4fb3-b363-3b7fe8e74483'
  contributor: 'b24988ac-6180-42a0-ab88-20f7382dd24c'
  eventHubsDataSender: '2b629674-e913-4c01-ae53-ef4638d8f975'
  keyVaultSecretsUser: '4633458b-17de-408a-b874-0445c86b69e6'
}

resource rg 'Microsoft.Resources/resourceGroups@2022-09-01' = {
  name: 'rg-${workload}-${env}-${regionCode}'
  location: location
  tags: tags
}

module storage 'modules/storage.bicep' = {
  name: 'storage'
  scope: rg
  params: {
    name: 'st${workload}${env}${regionCode}${suffix}'
    location: location
    tags: tags
    containers: containers
  }
}

module keyVault 'modules/keyvault.bicep' = {
  name: 'keyvault'
  scope: rg
  params: {
    name: 'kv-${workload}-${env}-${regionCode}-${suffix}'
    location: location
    tags: tags
  }
}

module logAnalytics 'modules/loganalytics.bicep' = {
  name: 'loganalytics'
  scope: rg
  params: {
    name: 'log-${workload}-${env}-${regionCode}'
    location: location
    tags: tags
  }
}

module monitoring 'modules/monitoring.bicep' = {
  name: 'monitoring'
  scope: rg
  params: {
    location: location
    tags: tags
    actionGroupName: 'ag-${workload}-${env}-${regionCode}'
    logAnalyticsId: logAnalytics.outputs.id
    alertEmail: alertEmail
    keyVaultName: keyVault.outputs.name
    logicAppName: 'logic-${workload}-slack-${env}-${regionCode}'
  }
}

module accessConnector 'modules/accessconnector.bicep' = {
  name: 'accessconnector'
  scope: rg
  params: {
    name: 'dbac-${workload}-${env}-${regionCode}'
    location: location
    tags: tags
  }
}

module dataFactory 'modules/datafactory.bicep' = {
  name: 'datafactory'
  scope: rg
  params: {
    name: 'adf-${workload}-${env}-${regionCode}-${suffix}'
    location: location
    tags: tags
    logAnalyticsId: logAnalytics.outputs.id
        repoConfiguration: {
      type: 'FactoryVSTSConfiguration'
      accountName: 'tharunkota'
      projectName: 'fraud-analytics'
      repositoryName: 'fraud-analytics-platform'
      collaborationBranch: 'main'
      rootFolder: '/adf'
      tenantId: subscription().tenantId
    }
  }
}

module databricks 'modules/databricks.bicep' = {
  name: 'databricks'
  scope: rg
  params: {
    name: 'dbw-${workload}-${env}-${regionCode}'
    location: location
    tags: tags
    managedResourceGroupName: 'rg-${workload}-${env}-${regionCode}-dbw-managed'
    sku: 'premium'
  }
}

// Data Factory can trigger Databricks jobs
module adfDatabricksAccess 'modules/databricks-role.bicep' = {
  name: 'adf-databricks-access'
  scope: rg
  params: {
    workspaceName: databricks.outputs.name
    principalId: dataFactory.outputs.principalId
    principalType: 'ServicePrincipal'
    roleDefinitionId: roles.contributor
  }
}

// ---- Streaming demo (switch on/off with deployStreaming) ----
module eventHubs 'modules/eventhubs.bicep' = if (deployStreaming) {
  name: 'eventhubs'
  scope: rg
  params: {
    name: 'evhns-${workload}-${env}-${regionCode}-${suffix}'
    location: location
    tags: tags
    keyVaultName: keyVault.outputs.name
  }
}

// You can send events from your laptop, signed in as yourself
module mySenderAccess 'modules/eventhub-role.bicep' = if (deployStreaming) {
  name: 'my-eventhub-sender'
  scope: rg
  params: {
    namespaceName: eventHubs.?outputs.namespaceName ?? ''
    hubName: eventHubs.?outputs.hubName ?? ''
    principalId: myPrincipalId
    principalType: 'User'
    roleDefinitionId: roles.eventHubsDataSender
  }
}

// Databricks can read secrets from Key Vault (for the Key Vault-backed secret scope)
module databricksSecretsAccess 'modules/keyvault-role.bicep' = if (deployStreaming) {
  name: 'databricks-keyvault-secrets'
  scope: rg
  params: {
    keyVaultName: keyVault.outputs.name
    principalId: databricksAppPrincipalId
    principalType: 'ServicePrincipal'
    roleDefinitionId: roles.keyVaultSecretsUser
  }
}

// Databricks (via the access connector) can read and write the Data Lake
module connectorStorageAccess 'modules/storage-role.bicep' = {
  name: 'connector-storage-access'
  scope: rg
  params: {
    storageName: storage.outputs.name
    principalId: accessConnector.outputs.principalId
    principalType: 'ServicePrincipal'
    roleDefinitionId: roles.storageBlobDataContributor
  }
}

// You can upload files to the Data Lake from your laptop
module myStorageAccess 'modules/storage-role.bicep' = {
  name: 'my-storage-access'
  scope: rg
  params: {
    storageName: storage.outputs.name
    principalId: myPrincipalId
    principalType: 'User'
    roleDefinitionId: roles.storageBlobDataContributor
  }
}

// You can manage secrets in Key Vault
module myKeyVaultAccess 'modules/keyvault-role.bicep' = {
  name: 'my-keyvault-access'
  scope: rg
  params: {
    keyVaultName: keyVault.outputs.name
    principalId: myPrincipalId
    principalType: 'User'
    roleDefinitionId: roles.keyVaultAdministrator
  }
}

// Data Factory can read landing files and write to bronze
module adfStorageAccess 'modules/storage-role.bicep' = {
  name: 'adf-storage-access'
  scope: rg
  params: {
    storageName: storage.outputs.name
    principalId: dataFactory.outputs.principalId
    principalType: 'ServicePrincipal'
    roleDefinitionId: roles.storageBlobDataContributor
  }
}

output resourceGroupName string = rg.name
output storageAccountName string = storage.outputs.name
output keyVaultName string = keyVault.outputs.name
output logAnalyticsName string = logAnalytics.outputs.name
output accessConnectorName string = accessConnector.outputs.name
output dataFactoryName string = dataFactory.outputs.name
output databricksWorkspaceUrl string = databricks.outputs.workspaceUrl
output eventHubsNamespace string = eventHubs.?outputs.namespaceName ?? ''
output actionGroupId string = monitoring.outputs.actionGroupId
