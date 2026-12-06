// Grants one principal one role on one event hub.
param namespaceName string
param hubName string
param principalId string
@allowed([
  'User'
  'ServicePrincipal'
])
param principalType string
param roleDefinitionId string

resource hub 'Microsoft.EventHub/namespaces/eventhubs@2021-11-01' existing = {
  name: '${namespaceName}/${hubName}'
}

resource assignment 'Microsoft.Authorization/roleAssignments@2022-04-01' = {
  name: guid(hub.id, principalId, roleDefinitionId)
  scope: hub
  properties: {
    roleDefinitionId: subscriptionResourceId('Microsoft.Authorization/roleDefinitions', roleDefinitionId)
    principalId: principalId
    principalType: principalType
  }
}
