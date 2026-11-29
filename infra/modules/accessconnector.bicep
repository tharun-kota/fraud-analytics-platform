// Databricks access connector: a managed identity Unity Catalog uses to reach storage.
param name string
param location string
param tags object

resource connector 'Microsoft.Databricks/accessConnectors@2023-05-01' = {
  name: name
  location: location
  tags: tags
  identity: {
    type: 'SystemAssigned'
  }
  properties: {}
}

output id string = connector.id
output name string = connector.name
output principalId string = connector.identity.principalId
