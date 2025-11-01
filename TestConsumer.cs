

using Confluent.Kafka;
using Polly;
using Polly.Retry;
using Reqnroll.BoDi;
using System.Text;

namespace TestConsumer
{
    public class TestConsumer : ITestConsumer, IDisposable
    {
        private readonly RetryPolicy _getMessageRetryPolicy;
        private readonly Dictionary<string, List<ConsumeResult<string, byte[]>>> _messageListDictionary = new();
        private readonly IConsumer<string, byte[]> _consumer;
        private CancellationTokenSource _cancellationTokenSource = new();
        private Task _consumeTask;
        private readonly bool _skipMessagesBeforeConsumerStart;
        private readonly List<string> _cloudEventTypes;
        private readonly bool _filterByEventType;
        private const string _typeHeader = "ce_type";

        internal TestConsumer(IConsumer<string, byte[]> consumer, IObjectContainer objectContainer)
        {
            _consumer = consumer ?? throw new ArgumentNullException(nameof(consumer));
            _ = objectContainer ?? throw new ArgumentNullException(nameof(objectContainer));
            var options = objectContainer.Resolve<TestConsumerOptions>();
            _ = options ?? throw new ArgumentNullException(nameof(options));

            SubscribeToListOfTopics(options.Topics);

            _getMessageRetryPolicy = Policy
                .Handle<NullReferenceException>()
                .Or<KeyNotFoundException>()
                .Or<InvalidOperationException>()
                .Or<MessageNotFoundException>()
                .WaitAndRetry(options.GetMessageRetryCount, retryAttempt => TimeSpan.FromSeconds(4));

            _skipMessagesBeforeConsumerStart = options.SkipMessagesBeforeConsumerStart;

            _filterByEventType = options.FilterByEventType;
            _cloudEventTypes = options.EventTypes;
            if (_filterByEventType && (_cloudEventTypes == null || _cloudEventTypes.Count == 0))
            {
                throw new ArgumentNullException(nameof(options.EventTypes), "Event types cannot be null or empty when filtering by event type.");
            }
        }

        public void Start(CancellationTokenSource cancellationTokenSource = null)
        {
            if (_consumeTask == null || _consumeTask.IsCanceled || _consumeTask.IsCompleted)
            {
                _cancellationTokenSource = cancellationTokenSource ?? new CancellationTokenSource();
                ConsumeMessages();
            }
            else
                throw new TestConsumerException("Failed to Start because associated Task is not null, cancelled, or completed");
        }

        public void Stop()
        {
            _cancellationTokenSource.Cancel();
        }

        private void SubscribeToListOfTopics(List<string> topics)
        {
            foreach (var topic in topics)
            {
                _messageListDictionary.Add(topic, new List<ConsumeResult<string, byte[]>>());
            }
            _consumer.Subscribe(topics);
        }

        private void ConsumeMessages()
        {
            CommitToHighWatermark();
            var consumerStartTime = DateTime.UtcNow;

            _consumeTask = Task.Run(() =>
            {
                while (!_cancellationTokenSource.Token.IsCancellationRequested)
                {
                    var consumeResult = _consumer.Consume(_cancellationTokenSource.Token);
                    if (consumeResult == null || (_skipMessagesBeforeConsumerStart && consumeResult.Message.Timestamp.UtcDateTime < consumerStartTime))
                    {
                        continue;
                    }

                    if (_filterByEventType && consumeResult.Message.Headers.TryGetLastBytes(_typeHeader, out var eventTypeBytes))
                    {
                        var eventType = Encoding.UTF8.GetString(eventTypeBytes);
                        if (!_cloudEventTypes.Contains(eventType, StringComparer.OrdinalIgnoreCase))
                        {
                            continue;
                        }
                    }
                    _messageListDictionary[consumeResult.Topic].Add(consumeResult);
                }
            }, _cancellationTokenSource.Token);
        }

        private void CommitToHighWatermark()
        {
            // we are unable to commit older messages because _consumer.Assignment always returns 0 until the consumer processes its first message
            _ = _consumer.Consume(TimeSpan.FromSeconds(5));

            foreach (var topicPartition in _consumer.Assignment)
            {
                var partitionOffset = _consumer.QueryWatermarkOffsets(topicPartition, TimeSpan.FromSeconds(10));
                _consumer.Commit(new List<TopicPartitionOffset>
                {
                    new(topicPartition, partitionOffset.High)
                });
            }
        }

        public void AssignTopicPartitionOffsetBasedOnTimestamp(string topic, int partitionCount, long epochTimestamp)
        {
            if (_consumer != null)
            {
                // Get the partitions for the topic
                var partitions = _consumer.Assignment;

                if (partitions.Count == 0)
                {
                    for (int i = 0; i < partitionCount; i++)
                    {
                        partitions.Add(new TopicPartition(topic, new Partition(i)));
                    }
                    _consumer.Assign(partitions);
                }

                var topicPartitionTimestamps = new List<TopicPartitionTimestamp>();
                foreach (var partition in partitions)
                {
                    topicPartitionTimestamps.Add(new TopicPartitionTimestamp(partition, new Timestamp(epochTimestamp, TimestampType.CreateTime)));
                }

                // Get the offsets for the given timestamps
                var offsets = _consumer.OffsetsForTimes(topicPartitionTimestamps, TimeSpan.FromSeconds(5));

                // Assign the offsets to the consumer
                foreach (var offset in offsets)
                {
                    if (offset.Offset != Offset.Unset)
                    {
                        _consumer.Seek(offset);
                    }
                }
            }
        }

        /// <summary>
        /// Gets the message from the list, if not found, retries every 4 seconds based on the set up retryCount
        /// </summary>
        /// <param name="topic">Message topic</param>
        /// <param name="predicate">Condition to check for the message</param>
        /// <param name="retryCount">Number of retries at 4 econd intervals. Null uses the default retry count set when TestConsumer is created </param>
        /// <returns></returns>
        /// <exception cref="MessageNotFoundException"></exception>
        public ConsumeResult<string, byte[]> GetMessage(string topic, Predicate<ConsumeResult<string, byte[]>> predicate, int? retryCount = null)
        {
            var retryPolicy = _getMessageRetryPolicy;
            if (retryCount.HasValue)
            {
                retryPolicy = Policy
                .Handle<NullReferenceException>()
                .Or<KeyNotFoundException>()
                .Or<InvalidOperationException>()
                .Or<MessageNotFoundException>()
                .WaitAndRetry(retryCount.Value, retryAttempt => TimeSpan.FromSeconds(4));
            }
            return retryPolicy.Execute(() =>
            {
                try
                {
                    return _messageListDictionary[topic].First(x => predicate(x));
                }
                catch (InvalidOperationException)
                {
                    throw new MessageNotFoundException("A message matching the predicate was not consumed.");
                }
            });
        }

        public List<ConsumeResult<string, byte[]>> GetMessages(string topic, Predicate<ConsumeResult<string, byte[]>> predicate, int? retryCount = null)
        {
            var retryPolicy = _getMessageRetryPolicy;
            if (retryCount.HasValue)
            {
                retryPolicy = Policy
                .Handle<NullReferenceException>()
                .Or<KeyNotFoundException>()
                .Or<InvalidOperationException>()
                .Or<MessageNotFoundException>()
                .WaitAndRetry(retryCount.Value, retryAttempt => TimeSpan.FromSeconds(4));
            }
            return retryPolicy.Execute(() =>
            {
                try
                {
                    var messages = _messageListDictionary[topic].Where(x => predicate(x)).ToList();
                    if (messages.Count == 0)
                        throw new MessageNotFoundException();
                    else
                        return messages;
                }
                catch (Exception ce)
                {
                    //If it gets here then no message was found
                    throw new MessageNotFoundException("A message matching the predicate was not consumed.");
                }
            });
        }


        public void Dispose()
        {
            Dispose(true);
            GC.SuppressFinalize(this);
        }

        protected virtual void Dispose(bool disposing)
        {
            if (_consumer != null)
            {
                Stop();
                _consumer.Unsubscribe();
                _consumer.Close();
                _consumer.Dispose();
            }
        }
    }
}
/// <summary>
/// Get's message JObject from ScenarioContext using key "Message"
/// </summary>
private JObject GetJObjectMessage()
{
    var msg = _scenarioContext.GetValue<ConsumeResult<string, byte[]>>(ScenarioContextKeys.Message);
    var value = msg.Message.Value;
    var messageFromBytes = Encoding.UTF8.GetString(value);
    var jObject = (JObject)JsonConvert.DeserializeObject(messageFromBytes);
    Assert.True(jObject != null, $"Message not available in Context with key {ScenarioContextKeys.Message}");
    return jObject;
}

[Then(@"the message should have a property `([^`]*)` equal to `([^`]*)`")]
public virtual void ThenTheMessageShouldHaveAPropertyXEqualToY(string propertyPath, string expectedValue)
{
    var jObject = GetJObjectMessage();
    var actualValue = ValidateJObjectContainsProperty<object>(jObject, propertyPath);
    expectedValue = _scenarioContext.TryGetValue(expectedValue, out string value) ? value : expectedValue;

    if (actualValue.GetType().Equals(typeof(JObject)))
    {
        Assert.Equal(JToken.Parse(expectedValue), actualValue);
    }
    else
    {
        Assert.Equal(expectedValue, actualValue.ToString());
    }
}
public static T ValidateJObjectContainsProperty<T>(JObject jObject, string propertyPath)
{
    var property = jObject.SelectToken(propertyPath, false);
    Assert.False(property == null, $"JObject did not contain a property at path {propertyPath}");
    var value = default(T);
    value = property.Value<T>();
    return value;
}


var payload = new DeviceEvent("dev1", "status", DateTime.UtcNow, new { temp = 22.5 });
var bytes = JsonSerializer.SerializeToUtf8Bytes(payload);
await producer.ProduceAsync("device-events", new Message<string, byte[]> { Key = payload.DeviceId, Value = bytes });

var res = consumer.Consume(TimeSpan.FromSeconds(5));
var evt = JsonSerializer.Deserialize<DeviceEvent>(res.Message.Value);
Assert.Equal("dev1", evt.DeviceId);