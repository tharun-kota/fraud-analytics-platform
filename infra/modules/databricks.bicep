// Azure Databricks workspace. 'trial' = 14 days of free Premium DBUs; switch to 'premium' afterwards.
param name string
param location string
param tags object
param managedResourceGroupName string

@allowed([
  'trial'
  'premium'
])
param sku string = 'trial'

resource workspace 'Microsoft.Databricks/workspaces@2023-02-01' = {
  name: name
  location: location
  tags: tags
  sku: {
    name: sku
  }
  properties: {
    managedResourceGroupId: subscriptionResourceId('Microsoft.Resources/resourceGroups', managedResourceGroupName)
  }
}

output id string = workspace.id
output name string = workspace.name
output workspaceUrl string = workspace.properties.workspaceUrl
