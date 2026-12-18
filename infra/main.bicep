// Core Azure resources for the fraud lakehouse. Deploy with:
//   az deployment group create -g <rg> -f infra/main.bicep -p env=dev
param env string = 'dev'
param location string = resourceGroup().location

@minValue(0)
@description('Days after which landing CSV drops are deleted. 0, the default, keeps them forever. Replaying a day means re-running bronze ingest from its landing files, so turning this on removes that path once the window passes. Only set it when the upstream export can be re-delivered, and read docs/operations.md first.')
param landingRetentionDays int = 0

var suffix = '${env}${uniqueString(resourceGroup().id)}'

resource lake 'Microsoft.Storage/storageAccounts@2023-01-01' = {
  name: take('fraudlake${suffix}', 24)
  location: location
  sku: { name: 'Standard_ZRS' }
  kind: 'StorageV2'
  properties: {
    isHnsEnabled: true
    minimumTlsVersion: 'TLS1_2'
    allowBlobPublicAccess: false
    supportsHttpsTrafficOnly: true
  }
}

resource blobService 'Microsoft.Storage/storageAccounts/blobServices@2023-01-01' = {
  parent: lake
  name: 'default'
  properties: {
    deleteRetentionPolicy: { enabled: true, days: 14 }
  }
}

resource container 'Microsoft.Storage/storageAccounts/blobServices/containers@2023-01-01' = {
  parent: blobService
  name: 'lakehouse'
}

// Off by default: replaying a day needs its landing files, so expiration is opt-in through
// landingRetentionDays. Nothing under bronze/, silver/ or gold/ is ever expired - Delta needs its
// files to stay. Read docs/operations.md before turning this on.
resource lifecycle 'Microsoft.Storage/storageAccounts/managementPolicies@2023-01-01' = if (landingRetentionDays > 0) {
  parent: lake
  name: 'default'
  properties: {
    policy: {
      rules: [
        {
          enabled: true
          name: 'expireLandingFiles'
          type: 'Lifecycle'
          definition: {
            filters: {
              blobTypes: [
                'blockBlob'
              ]
              prefixMatch: [
                'lakehouse/landing/'
              ]
            }
            actions: {
              baseBlob: {
                delete: {
                  daysAfterModificationGreaterThan: landingRetentionDays
                }
              }
            }
          }
        }
      ]
    }
  }
}

resource vault 'Microsoft.KeyVault/vaults@2023-07-01' = {
  name: take('fraud-kv-${suffix}', 24)
  location: location
  properties: {
    tenantId: subscription().tenantId
    sku: { family: 'A', name: 'standard' }
    enableRbacAuthorization: true
    enableSoftDelete: true
  }
}

resource databricks 'Microsoft.Databricks/workspaces@2024-05-01' = {
  name: 'fraud-dbx-${env}'
  location: location
  sku: { name: 'premium' }
  properties: {
    managedResourceGroupId: subscriptionResourceId('Microsoft.Resources/resourceGroups', 'fraud-dbx-${env}-managed')
  }
}

output storageAccountName string = lake.name
output databricksWorkspaceUrl string = databricks.properties.workspaceUrl
