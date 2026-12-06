using './main.bicep'

param owner = 'tharun-kota'
param myPrincipalId = readEnvironmentVariable('MY_PRINCIPAL_ID')
param deployStreaming = true
param databricksAppPrincipalId = readEnvironmentVariable('DATABRICKS_APP_PRINCIPAL_ID', '')
