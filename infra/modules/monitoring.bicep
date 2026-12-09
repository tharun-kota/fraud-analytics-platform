// Alerting: an action group (who to notify), a log alert rule (when to notify)
// and a Logic App that posts alerts to Slack, reading the webhook URL from Key Vault.
param location string
param tags object
param actionGroupName string
param logAnalyticsId string
param keyVaultName string
param logicAppName string

@description('Email address that receives alerts (supplied at deploy time, never stored in the repo)')
param alertEmail string

var keyVaultSecretsUser = '4633458b-17de-408a-b874-0445c86b69e6'

// Logic App expression fragments, so the Slack message below stays readable
var essentials = 'triggerBody()?[\'data\']?[\'essentials\']'
var firstCondition = 'triggerBody()?[\'data\']?[\'alertContext\']?[\'condition\']?[\'allOf\']?[0]'

resource keyVault 'Microsoft.KeyVault/vaults@2023-07-01' existing = {
  name: keyVaultName
}

resource slackLogicApp 'Microsoft.Logic/workflows@2019-05-01' = {
  name: logicAppName
  location: location
  tags: tags
  identity: {
    type: 'SystemAssigned'
  }
  properties: {
    state: 'Enabled'
    definition: {
      '$schema': 'https://schema.management.azure.com/providers/Microsoft.Logic/schemas/2016-06-01/workflowdefinition.json#'
      contentVersion: '1.0.0.0'
      triggers: {
        manual: {
          type: 'Request'
          kind: 'Http'
          inputs: {
            schema: {}
          }
        }
      }
      actions: {
        Get_Slack_webhook: {
          type: 'Http'
          runAfter: {}
          inputs: {
            method: 'GET'
            uri: '${keyVault.properties.vaultUri}secrets/slack-alerts-webhook-url?api-version=7.4'
            authentication: {
              type: 'ManagedServiceIdentity'
              audience: 'https://vault.azure.net'
            }
          }
          runtimeConfiguration: {
            secureData: {
              properties: [
                'outputs'
              ]
            }
          }
        }
        Post_to_Slack: {
          type: 'Http'
          runAfter: {
            Get_Slack_webhook: [
              'Succeeded'
            ]
          }
          inputs: {
            method: 'POST'
            uri: '@{body(\'Get_Slack_webhook\')?[\'value\']}'
            headers: {
              'Content-Type': 'application/json'
            }
            body: {
              text: ':rotating_light: *@{${essentials}?[\'alertRule\']}* (@{${essentials}?[\'severity\']}) is @{${essentials}?[\'monitorCondition\']}\nFired at: @{${essentials}?[\'firedDateTime\']} UTC\nFailed runs: @{${firstCondition}?[\'linkToSearchResultsUI\']}\nRunbook: docs/monitoring/runbook.md'
            }
          }
          runtimeConfiguration: {
            secureData: {
              properties: [
                'inputs'
              ]
            }
          }
        }
      }
    }
  }
}

// The Logic App may read secrets from Key Vault
resource logicAppSecretsAccess 'Microsoft.Authorization/roleAssignments@2022-04-01' = {
  name: guid(keyVault.id, slackLogicApp.id, keyVaultSecretsUser)
  scope: keyVault
  properties: {
    roleDefinitionId: subscriptionResourceId('Microsoft.Authorization/roleDefinitions', keyVaultSecretsUser)
    principalId: slackLogicApp.identity.principalId
    principalType: 'ServicePrincipal'
  }
}

resource actionGroup 'Microsoft.Insights/actionGroups@2023-01-01' = {
  name: actionGroupName
  location: 'global'
  tags: tags
  properties: {
    groupShortName: 'fraudalerts'
    enabled: true
    emailReceivers: [
      {
        name: 'owner-email'
        emailAddress: alertEmail
        useCommonAlertSchema: true
      }
    ]
    logicAppReceivers: [
      {
        name: 'slack-logic-app'
        resourceId: slackLogicApp.id
        callbackUrl: listCallbackUrl('${slackLogicApp.id}/triggers/manual', '2019-05-01').value
        useCommonAlertSchema: true
      }
    ]
  }
}

resource failedRunAlert 'Microsoft.Insights/scheduledQueryRules@2023-03-15-preview' = {
  name: 'alert-adf-pipeline-failed'
  location: location
  tags: tags
  properties: {
    displayName: 'ADF pipeline failed'
    description: 'A Data Factory pipeline run failed after all activity retries (includes the Databricks job step).'
    severity: 1
    enabled: true
    scopes: [
      logAnalyticsId
    ]
    evaluationFrequency: 'PT5M'
    windowSize: 'PT15M'
    criteria: {
      allOf: [
        {
          query: loadTextContent('../../docs/monitoring/05_alert_failed_pipeline_runs.kql')
          timeAggregation: 'Count'
          operator: 'GreaterThan'
          threshold: 0
          failingPeriods: {
            numberOfEvaluationPeriods: 1
            minFailingPeriodsToAlert: 1
          }
        }
      ]
    }
    autoMitigate: false
    muteActionsDuration: 'PT15M'
    actions: {
      actionGroups: [
        actionGroup.id
      ]
    }
  }
}

output actionGroupId string = actionGroup.id
