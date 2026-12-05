// Grants one principal one role on the Databricks workspace.
param workspaceName string
param principalId string
@allowed([
  'User'
  'ServicePrincipal'
])
param principalType string
param roleDefinitionId string

resource workspace 'Microsoft.Databricks/workspaces@2023-02-01' existing = {
  name: workspaceName
}

resource assignment 'Microsoft.Authorization/roleAssignments@2022-04-01' = {
  name: guid(workspace.id, principalId, roleDefinitionId)
  scope: workspace
  properties: {
    roleDefinitionId: subscriptionResourceId('Microsoft.Authorization/roleDefinitions', roleDefinitionId)
    principalId: principalId
    principalType: principalType
  }
}
