// Core Azure resources for the fraud lakehouse. Deploy with:
//   az deployment group create -g <rg> -f infra/main.bicep -p env=dev
param env string = 'dev'
param location string = resourceGroup().location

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

// Landing CSVs are re-readable from bronze, so expire them instead of paying for them forever.
// Nothing under bronze/, silver/ or gold/ is touched: Delta needs its files to stay.
resource lifecycle 'Microsoft.Storage/storageAccounts/managementPolicies@2023-01-01' = {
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
                  daysAfterModificationGreaterThan: 30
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
