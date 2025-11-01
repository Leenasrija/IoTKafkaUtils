using System;
using System.Threading.Tasks;
using Azure.Identity;
using Azure.Security.KeyVault.Keys;

namespace key_vault_console_app
{
    class Program
    {
        static async Task Main(string[] args)
        {
            const string keyName = "myKey";
            var keyVaultName = Environment.GetEnvironmentVariable("KEY_VAULT_NAME");
            var kvUri = $"https://{keyVaultName}.vault.azure.net";

            var client = new KeyClient(new Uri(kvUri), new DefaultAzureCredential());

            Console.Write($"Creating a key in {keyVaultName} called '{keyName}' ...");
            var createdKey = await client.CreateKeyAsync(keyName, KeyType.Rsa);
            Console.WriteLine("done.");

            Console.WriteLine($"Retrieving your key from {keyVaultName}.");
            var key = await client.GetKeyAsync(keyName);
            Console.WriteLine($"Your key version is '{key.Value.Properties.Version}'.");

            Console.Write($"Deleting your key from {keyVaultName} ...");
            var deleteOperation = await client.StartDeleteKeyAsync(keyName);
            // You only need to wait for completion if you want to purge or recover the key.
            await deleteOperation.WaitForCompletionAsync();
            Console.WriteLine("done.");

            Console.Write($"Purging your key from {keyVaultName} ...");
            await client.PurgeDeletedKeyAsync(keyName);
            Console.WriteLine(" done.");
        }
    }
}
public class KeyVaultUtils
{
    public static async Task AddSecretAsync(string keyVaultUri, string secretIdentifier, string secret)
    {
        var secretClient = new SecretClient(new Uri(keyVaultUri), new DefaultAzureCredential());

        await RecoverSecretIfDeletedAsync(secretClient, secretIdentifier);
        var secretResponse = await secretClient.SetSecretAsync(secretIdentifier, secret);
        Assert.True(secretResponse.GetRawResponse().Status.Equals(200));
    }

    public static async Task DeleteSecretAsync(string keyVaultUri, string secretIdentifier)
    {
        var secretClient = new SecretClient(new Uri(keyVaultUri), new DefaultAzureCredential());
        try
        {
            var operation = await secretClient.StartDeleteSecretAsync(secretIdentifier);
            await operation.WaitForCompletionAsync();
        }
        catch (Exception ex)
        {
            LogUtils.LogMessage($"deleting secret from KeyVault during cleanup failed: {ex.Message}");
        }
    }

    public static async Task RecoverSecretIfDeletedAsync(SecretClient secretClient, string identifier)
    {
        bool deletedSecretFound = false;
        try
        {
            await secretClient.GetDeletedSecretAsync(identifier);
            deletedSecretFound = true;
        }
        catch (RequestFailedException ex)
        {
            if (ex.Status != 404)
                throw;
            //Swallow if there is no deleted certificate to restore
        }
        if (deletedSecretFound)
        {
            var operation = await secretClient.StartRecoverDeletedSecretAsync(identifier);
            await operation.WaitForCompletionAsync();
        }
    }

    public static async Task<string> GetCertificateAsync(string keyVaultUri, string key)
    {
        var certClient = new CertificateClient(new Uri(keyVaultUri), new DefaultAzureCredential());
        Console.WriteLine($"{LogUtils.GetCommonLogDetails()} Trying to get certificate from KeyVault: {key}");
        var keyVaultGetResponse = await certClient.GetCertificateAsync(key);
        if (keyVaultGetResponse.GetRawResponse().Status != 200)
        {
            throw new AssertionException($"{LogUtils.GetCommonLogDetails()} Getting secret from keyvault failed");
        }
        LogUtils.LogMessage($"Getting secret from KeyVault successful: {key}");
        var secretId = new KeyVaultCertificateIdentifier(keyVaultGetResponse.Value.SecretId);

        var secretClient = new SecretClient(new Uri(keyVaultUri), new DefaultAzureCredential());
        var secretResponse = await secretClient.GetSecretAsync(secretId.Name, secretId.Version);
        var secret = secretResponse.Value;

        return secret.Value;
    }
}
blob service:
{
    var blobClient = new BlobServiceClient(new Uri(ConfigurationValues.AzureStorageFwMgmtEndpoint), new DefaultAzureCredential());
    var blobContainer = BlobStorageUtils.GetBlobContainerClient(blobClient, ConfigurationValues.AzureStorageFwPackagesContainer);
    Console.Write($"Uploading firmware package to blob");
    try
    {
        var res = await blobContainer.UploadBlobAsync(blobName, File.OpenRead(FilePath)).ConfigureAwait(false);
    }
    catch (Exception e)
    {
        Console.Write($"Exception occurred while uploading fwpackages to blob - {e.Message}");
    }
    Console.Write($"Uploading firmware manifest to blob");

    blobContainer = BlobStorageUtils.GetBlobContainerClient(blobClient, ConfigurationValues.AzureStorageFwImportManifestsContainer);
    blobName = path + "/ImportManifest.json";
    try
    {
        var res = await blobContainer.UploadBlobAsync(blobName, File.OpenRead(FilePath)).ConfigureAwait(false);
    }
    catch (Exception e)
    {
        Console.Write($"Exception occurred while uploading fwManifest to blob - {e.Message}");
    }
}
}