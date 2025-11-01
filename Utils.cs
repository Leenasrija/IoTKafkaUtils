Parallel Threading:
public async Task<HttpResponseMessage> CommissionDeviceAsync()
{
    var postUri = new Uri($"{_commissionUri}api/devices");
    var stringContent = new StringContent("");
    var request = new HttpRequestMessage(HttpMethod.Post, postUri);
    request.Content = stringContent;
    HttpResponseMessage response = await _client.SendAsync(request).ConfigureAwait(false);
    return response;
}

public async Task CommissionDevicesAsync(int numDevices)
{
    List<Task> commissions = new List<Task>();
    for (int i = 0; i < numDevices; i++)
    {
        commissions.Add(CommissionDeviceAsync());
    }
    await Task.WhenAll(commissions.ToArray());
}

var response = Task.Run(async () => await client.SendAsync(request)).Result;
var contents = Task.Run(async () => await response.Content.ReadAsStringAsync()).Result;