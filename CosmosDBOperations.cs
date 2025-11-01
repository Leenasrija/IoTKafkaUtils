DefaultAzureCredential credential = new();

CosmosClient client = new(
    accountEndpoint: "<azure-cosmos-db-nosql-account-endpoint>",
    tokenCredential: new DefaultAzureCredential()
);

Database database = client.GetDatabase("cosmicworks");
Container container = database.GetContainer("products");

public record Product(
    string id,
    string category,
    string name,
    int quantity,
    decimal price,
    bool clearance
);

Product item = new(
    id: "aaaaaaaa-0000-1111-2222-bbbbbbbbbbbb",
    category: "gear-surf-surfboards",
    name: "Yamba Surfboard",
    quantity: 12,
    price: 850.00m,
    clearance: false
);

ItemResponse<Product> response = await container.UpsertItemAsync<Product>(
    item: item,
    partitionKey: new PartitionKey("gear-surf-surfboards")
);

ItemResponse<Product> response = await container.ReadItemAsync<Product>(
    id: "aaaaaaaa-0000-1111-2222-bbbbbbbbbbbb",
    partitionKey: new PartitionKey("gear-surf-surfboards")
);
string query = "SELECT * FROM products p WHERE p.category = @category"

var query = new QueryDefinition(query)
  .WithParameter("@category", "gear-surf-surfboards");

using FeedIterator<Product> feed = container.GetItemQueryIterator<Product>(
    queryDefinition: query
);

List<Product> items = new();
while (feed.HasMoreResults)
{
    FeedResponse<Product> response = await feed.ReadNextAsync();
    foreach (Product item in response)
    {
        items.Add(item);
    }
}

SELECT VALUE
{
    firstName: e.name.first,
    lastName: e.name.last
}
FROM
    employees e
ORDER BY
    e.name.last DESC,
    e.name.first ASC

{
  "query": "SELECT TOP @pageSize * FROM products",
  "parameters": [
    {
      "name": "@pageSize",
      "value": 10
    }
  ]
}

    input.Select(family => family.parents[0].familyName);

LINQ lambda expression

input.Select(family => new
                       {
                           name = family.children[0].familyName,
                           grade = family.children[0].grade + 3
                       });
NoSQL

SELECT VALUE {
    "name":f.children[0].familyName,
    "grade": f.children[0].grade + 3
}
FROM Families f


MongoDB:
string connectionString = "<azure-cosmos-db-for-mongodb-connection-string>";

MongoClient client = new(connectionString);
IMongoDatabase database = client.GetDatabase("<database-name>");

IMongoCollection<Product> collection = database.GetCollection<Product>("<collection-name>");

public record Product(
    string id,
    string category,
    string name,
    int quantity,
    decimal price,
    bool clearance
);

Product document = new(
    id: "aaaaaaaa-0000-1111-2222-bbbbbbbbbbbb",
    category: "gear-surf-surfboards",
    name: "Yamba Surfboard",
    quantity: 12,
    price: 850.00m,
    clearance: false
);

await collection.ReplaceOneAsync<Product>(
    d => d.id == document.id,
    document,
    new ReplaceOptions { IsUpsert = true }
);

IAsyncCursor<Product> documents = await collection.FindAsync<Product>(
    d => d.id == "aaaaaaaa-0000-1111-2222-bbbbbbbbbbbb" && d.category == "gear-surf-surfboards"
);

Product? document = await documents.SingleOrDefaultAsync();

IQueryable<Product> documents = collection.AsQueryable().Where(
    d => d.category == "gear-surf-surfboards"
);

foreach (Product document in await documents.ToListAsync())
{
    // Do something with each item
}

var filter = Builders<BsonDocument>.Filter.Eq("_id", guidId);
var isFound = await _firmwareCollection.FindAsync(filter).ConfigureAwait(false);
if (isFound.SingleOrDefault() != null)
{
    var deleteResponse = await _firmwareCollection.DeleteOneAsync(filter).ConfigureAwait(false);
    Assert.Equal(1, deleteResponse.DeletedCount);
}

var package = GetPackagesBasedOnFilter("_id", packageId, tenantId);
package.FirstOrDefault().TryGetValue("Status", out var value);
Assert.Equal(status, value.AsString);

public List<BsonDocument> GetPackagesBasedOnFilter(string key, string value, string tenantId)
{
    IMongoCollection<BsonDocument> _firmwareCollection;
    _firmwareCollection = GetFwCollectionInstance(tenantId);
    var filter = Builders<BsonDocument>.Filter.Eq(key, value);
    return _firmwareCollection.Find(filter).ToList();
}

private static IMongoCollection<BsonDocument> GetFirmwarePackagesCollection(string tenantId)
{
    var mongoClient = new MongoClient(ConfigurationValues.FirmwareMgmtCosmosDbConnectionString);
    var databaseClient = mongoClient.GetDatabase(ConfigurationValues.FirmwareMgmtDatabaseName);

    if (string.IsNullOrEmpty(tenantId))
        throw new ArgumentNullException(nameof(tenantId), "tenantId must not be null or empty");
    else if (tenantId.Equals(Constants.TestTenantOneId))
    {
        return databaseClient.GetCollection<BsonDocument>(ConfigurationValues.TenantOneFwPackagesCollectionName);
    }
    else if (tenantId.Equals(Constants.TestTenantTwoId))
    {
        return databaseClient.GetCollection<BsonDocument>(ConfigurationValues.TenantTwoFwPackagesCollectionName);
    }
    else
    {
        throw new ArgumentException($"Unknown tenantId: {tenantId}", nameof(tenantId));
    }
}

private static IMongoCollection<BsonDocument> GetFirmwareDeviceTypesCollection()
{
    var mongoClient = new MongoClient(ConfigurationValues.FirmwareMgmtCosmosDbConnectionString);
    var databaseClient = mongoClient.GetDatabase(ConfigurationValues.FirmwareMgmtDatabaseName);
    return databaseClient.GetCollection<BsonDocument>(ConfigurationValues.FwDeviceTypesCollectionName);
}


var filter = Builders<BsonDocument>.Filter.Eq("_id", packageId);
var package = _firmwareCollection.Find(filter).FirstOrDefault();
BsonElement b = new BsonElement("Status", status);
package.SetElement(b);
await _firmwareCollection.FindOneAndUpdateAsync(filter, package).ConfigureAwait(false);

using Azure.Identity;
using Microsoft.Azure.Cosmos;
using Microsoft.Azure.Cosmos.Linq;
using Newtonsoft.Json.Linq;
using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Linq.Expressions;
using System.Threading;
using System.Threading.Tasks;

namespace Tests.Common.Utils
{
    public class CosmosDbSqlUtils
    {
        private static IDictionary<string, Container> _containerDict = new ConcurrentDictionary<string, Container>();

        public static Database GetCosmosClient(string endpoint, string databaseName)
        {
            var cosmosClient = new CosmosClient(endpoint, new DefaultAzureCredential());
            return cosmosClient.GetDatabase(databaseName);
        }

        public static Container GetCosmosDbContainer(Database database, string containerName)
        {
            if (_containerDict.TryGetValue(containerName, out var container))
            {
                return container;
            }
            container = database.GetContainer(containerName);
            _containerDict.TryAdd(containerName, container);
            return container;
        }


        public static async Task<JObject> GetRecordAsync(Container container, string key, CancellationToken cancellationToken = default)
        {
            try
            {
                var itemResponse = await container.ReadItemAsync<JObject>(key, new PartitionKey(key), new ItemRequestOptions(), cancellationToken).ConfigureAwait(false);
                return itemResponse.Resource;
            }
            catch (CosmosException ce)
            {
                Console.WriteLine($"{LogUtils.GetCommonLogDetails()} Get item async failed with exception {ce}");
            }
            return null;

        }

        public static async Task<JObject> GetRecordUsingQueryAsync(Container container, string query, CancellationToken cancellationToken = default)
        {
            try
            {
                var queryDefinition = new QueryDefinition(query);
                using var queryIterator = container.GetItemQueryIterator<JObject>(queryDefinition);
                var response = await queryIterator.ReadNextAsync();
                return response?.FirstOrDefault();
            }
            catch (CosmosException ce)
            {
                Console.WriteLine($"{LogUtils.GetCommonLogDetails()} GET item async failed with exception {ce}");
                throw;
            }
        }

        public static async Task<IEnumerable<T>> GetRecordsUsingQueryAsync<T>(Container container, Expression<Func<T, bool>> queryPredicate, CancellationToken cancellationToken = default)
        {
            try
            {
                IOrderedQueryable<T> queryable = container.GetItemLinqQueryable<T>();
                var matches = queryable
                    .Where(queryPredicate);

                using FeedIterator<T> linqFeed = GetFeedIterator(matches);
                var response = linqFeed.ToAsyncEnumerable();
                return await response.ToListAsync(cancellationToken);
            }
            catch (CosmosException ce)
            {
                Console.WriteLine($"{LogUtils.GetCommonLogDetails()} GET item async failed with exception {ce}");
                throw;
            }
        }

        public static async Task DeleteFactoryProvisionedDevicesByTenantandDeviceIDAsync(string tenantIdValue, string deviceId)
        {
            var factoryProvisionedContainerName = "factory-provisioned-records-" + tenantIdValue;
            Container container = GetCosmosDbContainer(ConfigurationValues.RegMgrDatabaseClient, factoryProvisionedContainerName);
            var itemResponse = await GetRecordAsync(container, deviceId).ConfigureAwait(false);
            if (itemResponse != null)
            {
                try
                {
                    await container.DeleteItemAsync<Device>(deviceId, new PartitionKey(deviceId));
                }
                catch (CosmosException ce)
                {
                    Console.WriteLine($"{LogUtils.GetCommonLogDetails()} Delete item async failed with exception {ce}");
                    throw;
                }
            }
        }

        public static async Task DeleteCertIdProductModelByProductModelIDAsync(string productModel)
        {
            string query = $"SELECT * FROM c WHERE c.productModel = '{productModel}'";

            var item = await GetRecordUsingQueryAsync(ConfigurationValues.CACertIdProductModelContainer, query);

            if (item != null)
            {
                // Extract id from JObject
                var id = item.Value<string>("id");
                if (string.IsNullOrEmpty(id))
                {
                    Console.WriteLine("Item found but 'id' property is missing or empty.");
                    return;
                }
                try
                {
                    await ConfigurationValues.CACertIdProductModelContainer.DeleteItemAsync<JObject>(
                        id,
                        new PartitionKey(id));
                    Console.WriteLine($"Deleted item with id {id}");
                }
                catch (CosmosException ce)
                {
                    Console.WriteLine($"{LogUtils.GetCommonLogDetails()} Delete item async failed with exception {ce}");
                    throw;
                }
            }
            else
            {
                Console.WriteLine($"No record found with productModel = {productModel}");
            }
        }

        public static async Task DeleteTenantDeviceMappingAsync(string deviceId)
        {
            Container container = ConfigurationValues.TenantDeviceMappingContainer;
            var itemResponse = await GetRecordAsync(container, deviceId).ConfigureAwait(false);
            if (itemResponse != null)
            {
                try
                {
                    await container.DeleteItemAsync<Device>(deviceId, new PartitionKey(deviceId));
                }
                catch (CosmosException ce)
                {
                    Console.WriteLine($"{LogUtils.GetCommonLogDetails()} Delete item async failed with exception {ce}");
                }
            }
        }

        public static async Task DeleteNonceFromDbAsync(string deviceId)
        {
            var itemResponse = await GetRecordAsync(ConfigurationValues.NonceContainer, deviceId).ConfigureAwait(false);
            if (itemResponse != null)
            {
                try
                {
                    await ConfigurationValues.NonceContainer.DeleteItemAsync<Device>(deviceId, new PartitionKey(deviceId));
                }
                catch (CosmosException ce)
                {
                    Console.WriteLine($"{LogUtils.GetCommonLogDetails()} Delete item async failed with exception {ce}");
                }
            }
        }

        public static async Task DeleteNoncesForDevice(string deviceId)
        {
            var nonceRecords = await GetRecordsUsingQueryAsync<NonceRecord>(ConfigurationValues.NonceContainer, x => x.deviceId == deviceId);
            try
            {
                foreach (var nonceRecord in nonceRecords)
                {
                    await ConfigurationValues.NonceContainer.DeleteItemAsync<NonceRecord>(nonceRecord.id, new PartitionKey(deviceId));
                }
            }
            catch (CosmosException ce)
            {
                Console.WriteLine($"{LogUtils.GetCommonLogDetails()} Delete item async failed with exception {ce}");
            }
        }

        public static FeedIterator<T> GetFeedIterator<T>(IQueryable<T> query)
        {
            return query.ToFeedIterator();
        }
    }
}
public async Task ValidateIfKeyRespondedIsWithinExpiryDateAndHasValidStatusAndState<T>(string keyId, string expiryDays, Container container, Func<T, DateTime> GetExpiryTime, Func<T, bool> GetStatus, Func<T, string> GetState)
{
    int days = Int32.Parse(expiryDays);
    DateTime currentUtcDate = DateTime.UtcNow.Date;

    // Calculates the exact last tick (one tick before midnight) of the day, that occurs 'expiryDays' days after today.
    DateTime expiryLimitDate = currentUtcDate.AddDays(days + 1).AddTicks(-1);

    await ConfigurationValues.AsyncRetryPolicy.ExecuteAsync(async () =>
    {
        FeedResponse<T>? response = null;
        // Use a parameterized query for keyId
        var queryDefinition = new QueryDefinition($"SELECT * FROM c WHERE c.id = @keyId")
            .WithParameter("@keyId", keyId);

        Console.WriteLine($"Executing query: {queryDefinition.QueryText} with keyId: {keyId}");

        var queryRequestOptions = new QueryRequestOptions
        {
            PartitionKey = new PartitionKey(keyId)
        };

        using var queryIterator = container.GetItemQueryIterator<T>(queryDefinition, requestOptions: queryRequestOptions);

        while (queryIterator.HasMoreResults)
        {
            response = await queryIterator.ReadNextAsync().ConfigureAwait(false);
            if (response.Count == 0)
            {
                throw new DocumentNotFoundException($"Expected records count : 1, actual records count : {response.Count}");
            }
            else
            {
                var item = response.FirstOrDefault();
                if (item == null)
                {
                    throw new InvalidOperationException("The response item is null.");
                }
                var expiryTime = GetExpiryTime(item);
                _testOutputHelper.WriteLine($"ExpiryLimitDateTime: {expiryLimitDate}");

                // Check if expiryTime is less than expiryLimitDate
                if (expiryTime >= expiryLimitDate)
                {
                    throw new InvalidOperationException($"The expiry time {expiryTime} is not within the expected range from {currentUtcDate} to {expiryLimitDate}.");
                }
                else
                {
                    Console.WriteLine("Expiry time is within the valid range.");
                }
                bool status = GetStatus(item);
                string state = GetState(item) ?? string.Empty; // Ensure state is not null

                Assert.True(status || state.Equals("New") || state.Equals("Installed"),
                    "The key status is invalid or the state is not one of the expected values.");
            }

        }
    });
}