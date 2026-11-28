// Phase 1 foundation: resource group plus core services.
targetScope = 'subscription'

@description('Azure region for all resources')
param location string = 'northeurope'
param workload string = 'fraud'
param env string = 'dev'
param regionCode string = 'neu'

@description('Owner tag value')
param owner string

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

output resourceGroupName string = rg.name
output storageAccountName string = storage.outputs.name
output keyVaultName string = keyVault.outputs.name
output logAnalyticsName string = logAnalytics.outputs.name
