// Event Hubs for the streaming demo. Standard tier includes the Kafka endpoint Databricks reads from.
// The listen key is written straight into Key Vault; it never appears in code or on a laptop.
param name string
param location string
param tags object
param keyVaultName string

resource namespace 'Microsoft.EventHub/namespaces@2021-11-01' = {
  name: name
  location: location
  tags: tags
  sku: {
    name: 'Standard'
    tier: 'Standard'
    capacity: 1
  }
}

resource hub 'Microsoft.EventHub/namespaces/eventhubs@2021-11-01' = {
  parent: namespace
  name: 'evh-transactions'
  properties: {
    partitionCount: 2
    messageRetentionInDays: 1
  }
}

resource listenRule 'Microsoft.EventHub/namespaces/eventhubs/authorizationRules@2021-11-01' = {
  parent: hub
  name: 'databricks-listen'
  properties: {
    rights: [
      'Listen'
    ]
  }
}

resource keyVault 'Microsoft.KeyVault/vaults@2023-07-01' existing = {
  name: keyVaultName
}

resource listenSecret 'Microsoft.KeyVault/vaults/secrets@2023-07-01' = {
  parent: keyVault
  name: 'evh-listen-connection-string'
  properties: {
    value: listenRule.listKeys().primaryConnectionString
  }
}

output namespaceName string = namespace.name
output hubId string = hub.id
output hubName string = hub.name
