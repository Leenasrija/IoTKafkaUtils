// Language: csharp
using System;
using System.Text;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Confluent.Kafka;
using Microsoft.Extensions.Logging;

// Example DTO
public record DeviceEvent(string DeviceId, string EventType, DateTime Timestamp, object Payload);

public static class JsonSerializerHelper
{
    // Serialize to UTF-8 bytes (byte[])
    public static byte[] SerializeToBytes<T>(T obj) =>
        JsonSerializer.SerializeToUtf8Bytes(obj, new JsonSerializerOptions { PropertyNamingPolicy = JsonNamingPolicy.CamelCase });

    // Deserialize from UTF-8 bytes
    public static T DeserializeFromBytes<T>(byte[] data) =>
        JsonSerializer.Deserialize<T>(data, new JsonSerializerOptions { PropertyNameCaseInsensitive = true });
}

public class KafkaJsonExample
{
    private readonly string _topic = "device-events";
    private readonly ProducerConfig _producerConfig;
    private readonly ConsumerConfig _consumerConfig;
    private readonly ILogger _logger;

    public KafkaJsonExample(string bootstrapServers, string username, string password, ILogger logger)
    {
        _logger = logger;
        _producerConfig = new ProducerConfig
        {
            BootstrapServers = bootstrapServers,
            SecurityProtocol = SecurityProtocol.SaslSsl,
            SaslMechanism = SaslMechanism.Plain,
            SaslUsername = username,
            SaslPassword = password
        };

        _consumerConfig = new ConsumerConfig
        {
            BootstrapServers = bootstrapServers,
            GroupId = "sdet-sample-group",
            AutoOffsetReset = AutoOffsetReset.Earliest,
            EnableAutoCommit = true,
            SecurityProtocol = SecurityProtocol.SaslSsl,
            SaslMechanism = SaslMechanism.Plain
        };
    }

    // Producer: produce object as JSON bytes
    public async Task ProduceDeviceEventAsync(DeviceEvent evt, CancellationToken ct = default)
    {
        using var producer = new ProducerBuilder<string, byte[]>(_producerConfig).Build();

        var key = evt.DeviceId;
        var value = JsonSerializerHelper.SerializeToBytes(evt);

        var message = new Message<string, byte[]>
        {
            Key = key,
            Value = value,
            // optional headers
            Headers = new Headers
            {
                { "ce-type", Encoding.UTF8.GetBytes(evt.EventType) },
                { "content-type", Encoding.UTF8.GetBytes("application/json") }
            },
            Timestamp = new Timestamp(evt.Timestamp)
        };

        try
        {
            var delivery = await producer.ProduceAsync(_topic, message, ct).ConfigureAwait(false);
            _logger.LogInformation("Produced to {TopicPartitionOffset}", delivery.TopicPartitionOffset);
        }
        catch (ProduceException<string, byte[]> ex)
        {
            _logger.LogError(ex, "Produce failed: {Reason}", ex.Error.Reason);
            throw;
        }

        producer.Flush(TimeSpan.FromSeconds(5));
    }

    // Consumer: consume and deserialize bytes to object
    public void StartConsuming(CancellationToken ct)
    {
        var consumer = new ConsumerBuilder<string, byte[]>(_consumerConfig)
            .SetValueDeserializer(Deserializers.ByteArray)
            .Build();

        consumer.Subscribe(_topic);

        Task.Run(() =>
        {
            try
            {
                while (!ct.IsCancellationRequested)
                {
                    try
                    {
                        var result = consumer.Consume(ct);
                        if (result?.Message?.Value == null) continue;

                        // Deserialize
                        var evt = JsonSerializerHelper.DeserializeFromBytes<DeviceEvent>(result.Message.Value);

                        // Optionally, get headers
                        if (result.Message.Headers.TryGetLastBytes("ce-type", out var etBytes))
                        {
                            var eventType = Encoding.UTF8.GetString(etBytes);
                            _logger.LogInformation("Header ce-type: {EventType}", eventType);
                        }

                        // Process
                        _logger.LogInformation("Consumed DeviceEvent: {DeviceId} {EventType} at {Offset}",
                            evt.DeviceId, evt.EventType, result.TopicPartitionOffset);

                        // If you need to commit offsets manually:
                        // consumer.Commit(result);
                    }
                    catch (ConsumeException ex)
                    {
                        _logger.LogError(ex, "Consume error: {Reason}", ex.Error.Reason);
                    }
                }
            }
            catch (OperationCanceledException)
            {
                _logger.LogInformation("Consumer cancelled.");
            }
            finally
            {
                consumer.Close();
                consumer.Dispose();
            }
        }, ct);
    }
}