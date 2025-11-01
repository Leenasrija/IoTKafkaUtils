
using Confluent.Kafka;


//
// Summary:
//     Defines a high-level Apache Kafka consumer (with key and value deserialization).
public interface IConsumer<TKey, TValue> : IClient, IDisposable
{
    //
    // Summary:
    //     Gets the (dynamic) group member id of this consumer (as set by the broker).
    string MemberId { get; }

    //
    // Summary:
    //     Gets the current partition assignment as set by Confluent.Kafka.Consumer`2.Assign(Confluent.Kafka.TopicPartition)
    //     or implicitly.
    List<TopicPartition> Assignment { get; }

    //
    // Summary:
    //     Gets the current topic subscription as set by Confluent.Kafka.Consumer`2.Subscribe(System.String).
    List<string> Subscription { get; }

    //
    // Summary:
    //     The current consumer group metadata associated with this consumer, or null if
    //     a GroupId has not been specified for the consumer. This metadata object should
    //     be passed to the transactional producer's Confluent.Kafka.IProducer`2.SendOffsetsToTransaction(System.Collections.Generic.IEnumerable{Confluent.Kafka.TopicPartitionOffset},Confluent.Kafka.IConsumerGroupMetadata,System.TimeSpan)
    //     method.
    IConsumerGroupMetadata ConsumerGroupMetadata { get; }

    //
    // Summary:
    //     Poll for new messages / events. Blocks until a consume result is available or
    //     the timeout period has elapsed.
    //
    // Parameters:
    //   millisecondsTimeout:
    //     The maximum period of time (in milliseconds) the call may block.
    //
    // Returns:
    //     The consume result.
    //
    // Exceptions:
    //   T:Confluent.Kafka.ConsumeException:
    //     Thrown when a call to this method is unsuccessful for any reason. Inspect the
    //     Error property of the exception for detailed information.
    //
    // Remarks:
    //     The partitions assigned/revoked and offsets committed handlers may be invoked
    //     as a side-effect of calling this method (on the same thread).
    ConsumeResult<TKey, TValue> Consume(int millisecondsTimeout);

    //
    // Summary:
    //     Poll for new messages / events. Blocks until a consume result is available or
    //     the operation has been cancelled.
    //
    // Parameters:
    //   cancellationToken:
    //     A cancellation token that can be used to cancel this operation.
    //
    // Returns:
    //     The consume result.
    //
    // Exceptions:
    //   T:Confluent.Kafka.ConsumeException:
    //     Thrown when a call to this method is unsuccessful for any reason (except cancellation
    //     by user). Inspect the Error property of the exception for detailed information.
    //
    //
    //   T:System.OperationCanceledException:
    //     Thrown on cancellation.
    //
    // Remarks:
    //     The partitions assigned/revoked and offsets committed handlers may be invoked
    //     as a side-effect of calling this method (on the same thread).
    ConsumeResult<TKey, TValue> Consume(CancellationToken cancellationToken = default(CancellationToken));

    //
    // Summary:
    //     Poll for new messages / events. Blocks until a consume result is available or
    //     the timeout period has elapsed.
    //
    // Parameters:
    //   timeout:
    //     The maximum period of time the call may block.
    //
    // Returns:
    //     The consume result.
    //
    // Exceptions:
    //   T:Confluent.Kafka.ConsumeException:
    //     Thrown when a call to this method is unsuccessful for any reason. Inspect the
    //     Error property of the exception for detailed information.
    //
    // Remarks:
    //     The partitions assigned/revoked and offsets committed handlers may be invoked
    //     as a side-effect of calling this method (on the same thread).
    ConsumeResult<TKey, TValue> Consume(TimeSpan timeout);

    //
    // Summary:
    //     Update the topic subscription. Any previous subscription will be unassigned and
    //     unsubscribed first.
    //
    // Parameters:
    //   topics:
    //     The topics to subscribe to. A regex can be specified to subscribe to the set
    //     of all matching topics (which is updated as topics are added / removed from the
    //     cluster). A regex must be front anchored to be recognized as a regex. e.g. ^myregex
    //
    //
    // Remarks:
    //     The topic subscription set denotes the desired set of topics to consume from.
    //     This set is provided to the consumer group leader (one of the group members)
    //     which uses the configured partition.assignment.strategy to allocate partitions
    //     of topics in the subscription set to the consumers in the group.
    void Subscribe(IEnumerable<string> topics);

    //
    // Summary:
    //     Sets the subscription set to a single topic. Any previous subscription will be
    //     unassigned and unsubscribed first.
    //
    // Parameters:
    //   topic:
    //     The topic to subscribe to. A regex can be specified to subscribe to the set of
    //     all matching topics (which is updated as topics are added / removed from the
    //     cluster). A regex must be front anchored to be recognized as a regex. e.g. ^myregex
    void Subscribe(string topic);

    //
    // Summary:
    //     Unsubscribe from the current subscription set.
    void Unsubscribe();

    //
    // Summary:
    //     Sets the current set of assigned partitions (the set of partitions the consumer
    //     will consume from) to a single partition. Note: The newly specified set is the
    //     complete set of partitions to consume from. If the consumer is already assigned
    //     to a set of partitions, the previous set will be replaced.
    //
    // Parameters:
    //   partition:
    //     The partition to consume from. Consumption will resume from the last committed
    //     offset, or according to the 'auto.offset.reset' configuration parameter if no
    //     offsets have been committed yet.
    void Assign(TopicPartition partition);

    //
    // Summary:
    //     Sets the current set of assigned partitions (the set of partitions the consumer
    //     will consume from) to a single partition. Note: The newly specified set is the
    //     complete set of partitions to consume from. If the consumer is already assigned
    //     to a set of partitions, the previous set will be replaced.
    //
    // Parameters:
    //   partition:
    //     The partition to consume from. If an offset value of Offset.Unset (-1001) is
    //     specified, consumption will resume from the last committed offset, or according
    //     to the 'auto.offset.reset' configuration parameter if no offsets have been committed
    //     yet.
    void Assign(TopicPartitionOffset partition);

    //
    // Summary:
    //     Sets the current set of assigned partitions (the set of partitions the consumer
    //     will consume from) to partitions. Note: The newly specified set is the complete
    //     set of partitions to consume from. If the consumer is already assigned to a set
    //     of partitions, the previous set will be replaced.
    //
    // Parameters:
    //   partitions:
    //     The set of partitions to consume from. If an offset value of Offset.Unset (-1001)
    //     is specified for a partition, consumption will resume from the last committed
    //     offset on that partition, or according to the 'auto.offset.reset' configuration
    //     parameter if no offsets have been committed yet.
    void Assign(IEnumerable<TopicPartitionOffset> partitions);

    //
    // Summary:
    //     Sets the current set of assigned partitions (the set of partitions the consumer
    //     will consume from) to partitions. Note: The newly specified set is the complete
    //     set of partitions to consume from. If the consumer is already assigned to a set
    //     of partitions, the previous set will be replaced.
    //
    // Parameters:
    //   partitions:
    //     The set of partitions to consume from. Consumption will resume from the last
    //     committed offset on each partition, or according to the 'auto.offset.reset' configuration
    //     parameter if no offsets have been committed yet.
    void Assign(IEnumerable<TopicPartition> partitions);

    //
    // Summary:
    //     Incrementally add partitions to the current assignment, starting consumption
    //     from the specified offsets.
    //
    // Parameters:
    //   partitions:
    //     The set of additional partitions to consume from. If an offset value of Offset.Unset
    //     (-1001) is specified for a partition, consumption will resume from the last committed
    //     offset on that partition, or according to the 'auto.offset.reset' configuration
    //     parameter if no offsets have been committed yet.
    void IncrementalAssign(IEnumerable<TopicPartitionOffset> partitions);

    //
    // Summary:
    //     Incrementally add partitions to the current assignment.
    //
    // Parameters:
    //   partitions:
    //     The set of additional partitions to consume from. Consumption will resume from
    //     the last committed offset on each partition, or according to the 'auto.offset.reset'
    //     configuration parameter if no offsets have been committed yet.
    void IncrementalAssign(IEnumerable<TopicPartition> partitions);

    //
    // Summary:
    //     Incrementally remove partitions to the current assignment.
    //
    // Parameters:
    //   partitions:
    //     The set of partitions to remove from the current assignment.
    void IncrementalUnassign(IEnumerable<TopicPartition> partitions);

    //
    // Summary:
    //     Remove the current set of assigned partitions and stop consumption.
    void Unassign();

    //
    // Summary:
    //     Store offsets for a single partition based on the topic/partition/offset of a
    //     consume result. The offset will be committed according to `auto.commit.interval.ms`
    //     (and `enable.auto.commit`) or manual offset-less commit().
    //
    // Parameters:
    //   result:
    //     A consume result used to determine the offset to store and topic/partition.
    //
    // Returns:
    //     Current stored offset or a partition specific error.
    //
    // Exceptions:
    //   T:Confluent.Kafka.KafkaException:
    //     Thrown if the request failed.
    //
    //   T:Confluent.Kafka.TopicPartitionOffsetException:
    //     Thrown if result is in error.
    //
    // Remarks:
    //     `enable.auto.offset.store` must be set to "false" when using this API.
    void StoreOffset(ConsumeResult<TKey, TValue> result);

    //
    // Summary:
    //     Store offsets for a single partition. The offset will be committed (written)
    //     to the offset store according to `auto.commit.interval.ms` or manual offset-less
    //     commit(). Calling this method in itself does not commit offsets, only store them
    //     for future commit.
    //
    // Parameters:
    //   offset:
    //     The offset to be committed.
    //
    // Exceptions:
    //   T:Confluent.Kafka.KafkaException:
    //     Thrown if the request failed.
    //
    // Remarks:
    //     `enable.auto.offset.store` must be set to "false" when using this API.
    void StoreOffset(TopicPartitionOffset offset);

    //
    // Summary:
    //     Commit all offsets for the current assignment.
    //
    // Exceptions:
    //   T:Confluent.Kafka.KafkaException:
    //     Thrown if the request failed.
    //
    //   T:Confluent.Kafka.TopicPartitionOffsetException:
    //     Thrown if any of the constituent results is in error. The entire result (which
    //     may contain constituent results that are not in error) is available via the Confluent.Kafka.TopicPartitionOffsetException.Results
    //     property of the exception.
    List<TopicPartitionOffset> Commit();

    //
    // Summary:
    //     Commit an explicit list of offsets.
    //
    // Parameters:
    //   offsets:
    //     The topic/partition offsets to commit.
    //
    // Exceptions:
    //   T:Confluent.Kafka.KafkaException:
    //     Thrown if the request failed.
    //
    //   T:Confluent.Kafka.TopicPartitionOffsetException:
    //     Thrown if any of the constituent results is in error. The entire result (which
    //     may contain constituent results that are not in error) is available via the Confluent.Kafka.TopicPartitionOffsetException.Results
    //     property of the exception.
    void Commit(IEnumerable<TopicPartitionOffset> offsets);

    //
    // Summary:
    //     Commits an offset based on the topic/partition/offset of a ConsumeResult.
    //
    // Parameters:
    //   result:
    //     The ConsumeResult instance used to determine the committed offset.
    //
    // Exceptions:
    //   T:Confluent.Kafka.KafkaException:
    //     Thrown if the request failed.
    //
    //   T:Confluent.Kafka.TopicPartitionOffsetException:
    //     Thrown if the result is in error.
    //
    // Remarks:
    //     A consumer at position N has consumed messages with offsets up to N-1 and will
    //     next receive the message with offset N. Hence, this method commits an offset
    //     of result.Offset + 1.
    void Commit(ConsumeResult<TKey, TValue> result);

    //
    // Summary:
    //     Seek to on the specified topic partition which is either an absolute or logical
    //     offset. This must only be done for partitions that are currently being consumed
    //     (i.e., have been Assign()ed). To set the start offset for not-yet-consumed partitions
    //     you should use the Assign method instead.
    //
    // Parameters:
    //   tpo:
    //     The topic partition to seek on and the offset to seek to.
    //
    // Exceptions:
    //   T:Confluent.Kafka.KafkaException:
    //     Thrown if the request failed.
    void Seek(TopicPartitionOffset tpo);

    //
    // Summary:
    //     Pause consumption for the provided list of partitions.
    //
    // Parameters:
    //   partitions:
    //     The partitions to pause consumption of.
    //
    // Exceptions:
    //   T:Confluent.Kafka.KafkaException:
    //     Thrown if the request failed.
    //
    //   T:Confluent.Kafka.TopicPartitionException:
    //     Per partition success or error.
    void Pause(IEnumerable<TopicPartition> partitions);

    //
    // Summary:
    //     Resume consumption for the provided list of partitions.
    //
    // Parameters:
    //   partitions:
    //     The partitions to resume consumption of.
    //
    // Exceptions:
    //   T:Confluent.Kafka.KafkaException:
    //     Thrown if the request failed.
    //
    //   T:Confluent.Kafka.TopicPartitionException:
    //     Per partition success or error.
    void Resume(IEnumerable<TopicPartition> partitions);

    //
    // Summary:
    //     Retrieve current committed offsets for the current assignment. The offset field
    //     of each requested partition will be set to the offset of the last consumed message,
    //     or Offset.Unset in case there was no previous message, or, alternately a partition
    //     specific error may also be returned.
    //
    // Parameters:
    //   timeout:
    //     The maximum period of time the call may block.
    //
    // Exceptions:
    //   T:Confluent.Kafka.KafkaException:
    //     Thrown if the request failed.
    //
    //   T:Confluent.Kafka.TopicPartitionOffsetException:
    //     Thrown if any of the constituent results is in error. The entire result (which
    //     may contain constituent results that are not in error) is available via the Confluent.Kafka.TopicPartitionOffsetException.Results
    //     property of the exception.
    List<TopicPartitionOffset> Committed(TimeSpan timeout);

    //
    // Summary:
    //     Retrieve current committed offsets for the specified topic partitions. The offset
    //     field of each requested partition will be set to the offset of the last consumed
    //     message, or Offset.Unset in case there was no previous message, or, alternately
    //     a partition specific error may also be returned.
    //
    // Parameters:
    //   partitions:
    //     the partitions to get the committed offsets for.
    //
    //   timeout:
    //     The maximum period of time the call may block.
    //
    // Exceptions:
    //   T:Confluent.Kafka.KafkaException:
    //     Thrown if the request failed.
    //
    //   T:Confluent.Kafka.TopicPartitionOffsetException:
    //     Thrown if any of the constituent results is in error. The entire result (which
    //     may contain constituent results that are not in error) is available via the Confluent.Kafka.TopicPartitionOffsetException.Results
    //     property of the exception.
    List<TopicPartitionOffset> Committed(IEnumerable<TopicPartition> partitions, TimeSpan timeout);

    //
    // Summary:
    //     Gets the current position (offset) for the specified topic / partition. The offset
    //     field of each requested partition will be set to the offset of the last consumed
    //     message + 1, or Offset.Unset in case there was no previous message consumed by
    //     this consumer.
    //
    // Exceptions:
    //   T:Confluent.Kafka.KafkaException:
    //     Thrown if the request failed.
    Offset Position(TopicPartition partition);

    //
    // Summary:
    //     Look up the offsets for the given partitions by timestamp. The returned offset
    //     for each partition is the earliest offset for which the timestamp is greater
    //     than or equal to the given timestamp. If the provided timestamp exceeds that
    //     of the last message in the partition, a value of Offset.End (-1) will be returned.
    //
    //
    // Parameters:
    //   timestampsToSearch:
    //     The mapping from partition to the timestamp to look up.
    //
    //   timeout:
    //     The maximum period of time the call may block.
    //
    // Returns:
    //     A mapping from partition to the timestamp and offset of the first message with
    //     timestamp greater than or equal to the target timestamp.
    //
    // Exceptions:
    //   T:Confluent.Kafka.KafkaException:
    //     Thrown if the operation fails.
    //
    //   T:Confluent.Kafka.TopicPartitionOffsetException:
    //     Thrown if any of the constituent results is in error. The entire result (which
    //     may contain constituent results that are not in error) is available via the Confluent.Kafka.TopicPartitionOffsetException.Results
    //     property of the exception.
    //
    // Remarks:
    //     The consumer does not need to be assigned to the requested partitions.
    List<TopicPartitionOffset> OffsetsForTimes(IEnumerable<TopicPartitionTimestamp> timestampsToSearch, TimeSpan timeout);

    //
    // Summary:
    //     Get the last cached low (oldest available / beginning) and high (newest/end)
    //     offsets for a topic/partition. Does not block.
    //
    // Parameters:
    //   topicPartition:
    //     The topic partition of interest.
    //
    // Returns:
    //     The requested WatermarkOffsets (see that class for additional documentation).
    //
    //
    // Remarks:
    //     The low offset is updated periodically (if statistics.interval.ms is set) while
    //     the high offset is updated on each fetched message set from the broker. If there
    //     is no cached offset (either low or high, or both) then Offset.Unset will be returned
    //     for the respective offset.
    WatermarkOffsets GetWatermarkOffsets(TopicPartition topicPartition);

    //
    // Summary:
    //     Query the Kafka cluster for low (oldest available/beginning) and high (newest/end)
    //     offsets for the specified topic/partition. This is a blocking call - always contacts
    //     the cluster for the required information.
    //
    // Parameters:
    //   topicPartition:
    //     The topic/partition of interest.
    //
    //   timeout:
    //     The maximum period of time the call may block.
    //
    // Returns:
    //     The requested WatermarkOffsets (see that class for additional documentation).
    WatermarkOffsets QueryWatermarkOffsets(TopicPartition topicPartition, TimeSpan timeout);

    //
    // Summary:
    //     Commits offsets (if auto commit is enabled), alerts the group coordinator that
    //     the consumer is exiting the group then releases all resources used by this consumer.
    //     You should call Confluent.Kafka.Consumer`2.Close instead of Confluent.Kafka.Consumer`2.Dispose
    //     (or just before) to ensure a timely consumer group rebalance. If you do not call
    //     Confluent.Kafka.Consumer`2.Close or Confluent.Kafka.Consumer`2.Unsubscribe, the
    //     group will rebalance after a timeout specified by the group's `session.timeout.ms`.
    //     Note: the partition assignment and partitions revoked handlers may be called
    //     as a side-effect of calling this method.
    //
    // Exceptions:
    //   T:Confluent.Kafka.KafkaException:
    //     Thrown if the operation fails.
    void Close();
}

//--------------------------------------------------------------------------------------------------------------------------------------
//
// Summary:
//     Defines a high-level Apache Kafka producer client that provides key and value
//     serialization.
public interface IProducer<TKey, TValue> : IClient, IDisposable
{
    //
    // Summary:
    //     Asynchronously send a single message to a Kafka topic. The partition the message
    //     is sent to is determined by the partitioner defined using the 'partitioner' configuration
    //     property.
    //
    // Parameters:
    //   topic:
    //     The topic to produce the message to.
    //
    //   message:
    //     The message to produce.
    //
    //   cancellationToken:
    //     A cancellation token to observe whilst waiting the returned task to complete.
    //
    //
    // Returns:
    //     A Task which will complete with a delivery report corresponding to the produce
    //     request, or an exception if an error occured.
    //
    // Exceptions:
    //   T:Confluent.Kafka.ProduceException`2:
    //     Thrown in response to any produce request that was unsuccessful for any reason
    //     (excluding user application logic errors). The Error property of the exception
    //     provides more detailed information.
    //
    //   T:System.ArgumentException:
    //     Thrown in response to invalid argument values.
    Task<DeliveryResult<TKey, TValue>> ProduceAsync(string topic, Message<TKey, TValue> message, CancellationToken cancellationToken = default(CancellationToken));

    //
    // Summary:
    //     Asynchronously send a single message to a Kafka topic/partition.
    //
    // Parameters:
    //   topicPartition:
    //     The topic partition to produce the message to.
    //
    //   message:
    //     The message to produce.
    //
    //   cancellationToken:
    //     A cancellation token to observe whilst waiting the returned task to complete.
    //
    //
    // Returns:
    //     A Task which will complete with a delivery report corresponding to the produce
    //     request, or an exception if an error occured.
    //
    // Exceptions:
    //   T:Confluent.Kafka.ProduceException`2:
    //     Thrown in response to any produce request that was unsuccessful for any reason
    //     (excluding user application logic errors). The Error property of the exception
    //     provides more detailed information.
    //
    //   T:System.ArgumentException:
    //     Thrown in response to invalid argument values.
    Task<DeliveryResult<TKey, TValue>> ProduceAsync(TopicPartition topicPartition, Message<TKey, TValue> message, CancellationToken cancellationToken = default(CancellationToken));

    //
    // Summary:
    //     Asynchronously send a single message to a Kafka topic. The partition the message
    //     is sent to is determined by the partitioner defined using the 'partitioner' configuration
    //     property.
    //
    // Parameters:
    //   topic:
    //     The topic to produce the message to.
    //
    //   message:
    //     The message to produce.
    //
    //   deliveryHandler:
    //     A delegate that will be called with a delivery report corresponding to the produce
    //     request (if enabled).
    //
    // Exceptions:
    //   T:Confluent.Kafka.ProduceException`2:
    //     Thrown in response to any error that is known immediately (excluding user application
    //     logic errors), for example ErrorCode.Local_QueueFull. Asynchronous notification
    //     of unsuccessful produce requests is made available via the deliveryHandler parameter
    //     (if specified). The Error property of the exception / delivery report provides
    //     more detailed information.
    //
    //   T:System.ArgumentException:
    //     Thrown in response to invalid argument values.
    //
    //   T:System.InvalidOperationException:
    //     Thrown in response to error conditions that reflect an error in the application
    //     logic of the calling application.
    void Produce(string topic, Message<TKey, TValue> message, Action<DeliveryReport<TKey, TValue>> deliveryHandler = null);

    //
    // Summary:
    //     Asynchronously send a single message to a Kafka topic partition.
    //
    // Parameters:
    //   topicPartition:
    //     The topic partition to produce the message to.
    //
    //   message:
    //     The message to produce.
    //
    //   deliveryHandler:
    //     A delegate that will be called with a delivery report corresponding to the produce
    //     request (if enabled).
    //
    // Exceptions:
    //   T:Confluent.Kafka.ProduceException`2:
    //     Thrown in response to any error that is known immediately (excluding user application
    //     logic errors), for example ErrorCode.Local_QueueFull. Asynchronous notification
    //     of unsuccessful produce requests is made available via the deliveryHandler parameter
    //     (if specified). The Error property of the exception / delivery report provides
    //     more detailed information.
    //
    //   T:System.ArgumentException:
    //     Thrown in response to invalid argument values.
    //
    //   T:System.InvalidOperationException:
    //     Thrown in response to error conditions that reflect an error in the application
    //     logic of the calling application.
    void Produce(TopicPartition topicPartition, Message<TKey, TValue> message, Action<DeliveryReport<TKey, TValue>> deliveryHandler = null);

    //
    // Summary:
    //     Poll for callback events.
    //
    // Parameters:
    //   timeout:
    //     The maximum period of time to block if no callback events are waiting. You should
    //     typically use a relatively short timeout period because this operation cannot
    //     be cancelled.
    //
    // Returns:
    //     Returns the number of events served since the last call to this method or if
    //     this method has not yet been called, over the lifetime of the producer.
    int Poll(TimeSpan timeout);

    //
    // Summary:
    //     Wait until all outstanding produce requests and delivery report callbacks are
    //     completed. [API-SUBJECT-TO-CHANGE] - the semantics and/or type of the return
    //     value is subject to change.
    //
    // Parameters:
    //   timeout:
    //     The maximum length of time to block. You should typically use a relatively short
    //     timeout period and loop until the return value becomes zero because this operation
    //     cannot be cancelled.
    //
    // Returns:
    //     The current librdkafka out queue length. This should be interpreted as a rough
    //     indication of the number of messages waiting to be sent to or acknowledged by
    //     the broker. If zero, there are no outstanding messages or callbacks. Specifically,
    //     the value is equal to the sum of the number of produced messages for which a
    //     delivery report has not yet been handled and a number which is less than or equal
    //     to the number of pending delivery report callback events (as determined by the
    //     number of outstanding protocol requests).
    //
    // Remarks:
    //     This method should typically be called prior to destroying a producer instance
    //     to make sure all queued and in-flight produce requests are completed before terminating.
    //     The wait time is bounded by the timeout parameter. A related configuration parameter
    //     is message.timeout.ms which determines the maximum length of time librdkafka
    //     attempts to deliver a message before giving up and so also affects the maximum
    //     time a call to Flush may block. Where this Producer instance shares a Handle
    //     with one or more other producer instances, the Flush method will wait on messages
    //     produced by the other producer instances as well.
    int Flush(TimeSpan timeout);

    //
    // Summary:
    //     Wait until all outstanding produce requests and delivery report callbacks are
    //     completed.
    //
    // Parameters:
    //   cancellationToken:
    //     A cancellation token to observe whilst waiting the returned task to complete.
    //
    //
    // Exceptions:
    //   T:System.OperationCanceledException:
    //     Thrown if the operation is cancelled.
    //
    // Remarks:
    //     This method should typically be called prior to destroying a producer instance
    //     to make sure all queued and in-flight produce requests are completed before terminating.
    //     A related configuration parameter is message.timeout.ms which determines the
    //     maximum length of time librdkafka attempts to deliver a message before giving
    //     up and so also affects the maximum time a call to Flush may block. Where this
    //     Producer instance shares a Handle with one or more other producer instances,
    //     the Flush method will wait on messages produced by the other producer instances
    //     as well.
    void Flush(CancellationToken cancellationToken = default(CancellationToken));

    //
    // Summary:
    //     Initialize transactions for the producer instance. This function ensures any
    //     transactions initiated by previous instances of the producer with the same TransactionalId
    //     are completed. If the previous instance failed with a transaction in progress
    //     the previous transaction will be aborted. This function needs to be called before
    //     any other transactional or produce functions are called when the TransactionalId
    //     is configured. If the last transaction had begun completion (following transaction
    //     commit) but not yet finished, this function will await the previous transaction's
    //     completion. When any previous transactions have been fenced this function will
    //     acquire the internal producer id and epoch, used in all future transactional
    //     messages issued by this producer instance. Upon successful return from this function
    //     the application has to perform at least one of the following operations within
    //     TransactionalTimeoutMs to avoid timing out the transaction on the broker: * ProduceAsync
    //     (et.al) * SendOffsetsToTransaction * CommitTransaction * AbortTransaction
    //
    // Parameters:
    //   timeout:
    //     The maximum length of time this method may block.
    //
    // Exceptions:
    //   T:Confluent.Kafka.KafkaRetriableException:
    //     Thrown if an error occured, and the operation may be retried.
    //
    //   T:Confluent.Kafka.KafkaException:
    //     Thrown on all other errors.
    void InitTransactions(TimeSpan timeout);

    //
    // Summary:
    //     Begin a new transaction. InitTransactions must have been called successfully
    //     (once) before this function is called. Any messages produced, offsets sent (SendOffsetsToTransaction),
    //     etc, after the successful return of this function will be part of the transaction
    //     and committed or aborted atomatically. Finish the transaction by calling CommitTransaction
    //     or abort the transaction by calling AbortTransaction.
    //
    // Exceptions:
    //   T:Confluent.Kafka.KafkaException:
    //     Thrown on all errors.
    void BeginTransaction();

    //
    // Summary:
    //     Commit the current transaction (as started with BeginTransaction). Any outstanding
    //     messages will be flushed (delivered) before actually committing the transaction.
    //     If any of the outstanding messages fail permanently the current transaction will
    //     enter the abortable error state, in this case the application must call AbortTransaction
    //     before attempting a new transaction with BeginTransaction. IMPORTANT NOTE: It
    //     is currently strongly recommended that the application call CommitTransaction
    //     without specifying a timeout (which will block up to the remaining transaction
    //     timeout - ProducerConfig.TransactionTimeoutMs) because the Transactional Producer's
    //     API timeout handling is inconsistent with the underlying protocol requests (known
    //     issue).
    //
    // Parameters:
    //   timeout:
    //     The maximum length of time this method may block.
    //
    // Exceptions:
    //   T:Confluent.Kafka.KafkaTxnRequiresAbortException:
    //     Thrown if the application must call AbortTransaction and start a new transaction
    //     with BeginTransaction if it wishes to proceed with transactions.
    //
    //   T:Confluent.Kafka.KafkaRetriableException:
    //     Thrown if an error occured, and the operation may be retried.
    //
    //   T:Confluent.Kafka.KafkaException:
    //     Thrown on all other errors.
    void CommitTransaction(TimeSpan timeout);

    //
    // Summary:
    //     Commit the current transaction (as started with BeginTransaction). Any outstanding
    //     messages will be flushed (delivered) before actually committing the transaction.
    //     If any of the outstanding messages fail permanently the current transaction will
    //     enter the abortable error state, in this case the application must call AbortTransaction
    //     before attempting a new transaction with BeginTransaction.
    //
    // Exceptions:
    //   T:Confluent.Kafka.KafkaTxnRequiresAbortException:
    //     Thrown if the application must call AbortTransaction and start a new transaction
    //     with BeginTransaction if it wishes to proceed with transactions.
    //
    //   T:Confluent.Kafka.KafkaRetriableException:
    //     Thrown if an error occured, and the operation may be retried.
    //
    //   T:Confluent.Kafka.KafkaException:
    //     Thrown on all other errors.
    void CommitTransaction();

    //
    // Summary:
    //     Aborts the ongoing transaction. This function should also be used to recover
    //     from non-fatal abortable transaction errors. Any outstanding messages will be
    //     purged and fail. IMPORTANT NOTE: It is currently strongly recommended that the
    //     application call AbortTransaction without specifying a timeout (which will block
    //     up to the remaining transaction timeout - ProducerConfig.TransactionTimeoutMs)
    //     because the Transactional Producer's API timeout handling is inconsistent with
    //     the underlying protocol requests (known issue).
    //
    // Parameters:
    //   timeout:
    //     The maximum length of time this method may block.
    //
    // Exceptions:
    //   T:Confluent.Kafka.KafkaRetriableException:
    //     Thrown if an error occured, and the operation may be retried.
    //
    //   T:Confluent.Kafka.KafkaException:
    //     Thrown on all other errors.
    void AbortTransaction(TimeSpan timeout);

    //
    // Summary:
    //     Aborts the ongoing transaction. This function should also be used to recover
    //     from non-fatal abortable transaction errors. Any outstanding messages will be
    //     purged and fail.
    //
    // Exceptions:
    //   T:Confluent.Kafka.KafkaRetriableException:
    //     Thrown if an error occured, and the operation may be retried.
    //
    //   T:Confluent.Kafka.KafkaException:
    //     Thrown on all other errors.
    void AbortTransaction();

    //
    // Summary:
    //     Sends a list of topic partition offsets to the consumer group coordinator for
    //     groupMetadata, and marks the offsets as part part of the current transaction.
    //     These offsets will be considered committed only if the transaction is committed
    //     successfully. The offsets should be the next message your application will consume,
    //     i.e., the last processed message's offset + 1 for each partition. Either track
    //     the offsets manually during processing or use Position property (on the consumer)
    //     to get the current offsets for the partitions assigned to the consumer. Use this
    //     method at the end of a consume-transform-produce loop prior to committing the
    //     transaction with CommitTransaction.
    //
    // Parameters:
    //   offsets:
    //     List of offsets to commit to the consumer group upon successful commit of the
    //     transaction. Offsets should be the next message to consume, e.g., last processed
    //     message + 1.
    //
    //   groupMetadata:
    //     The consumer group metadata acquired via Confluent.Kafka.IConsumer`2.ConsumerGroupMetadata
    //
    //
    //   timeout:
    //     The maximum length of time this method may block.
    //
    // Exceptions:
    //   T:System.ArgumentException:
    //     Thrown if group metadata is invalid.
    //
    //   T:Confluent.Kafka.KafkaTxnRequiresAbortException:
    //     Thrown if the application must call AbortTransaction and start a new transaction
    //     with BeginTransaction if it wishes to proceed with transactions.
    //
    //   T:Confluent.Kafka.KafkaRetriableException:
    //     Thrown if an error occured, and the operation may be retried.
    //
    //   T:Confluent.Kafka.KafkaException:
    //     Thrown on all other errors.
    void SendOffsetsToTransaction(IEnumerable<TopicPartitionOffset> offsets, IConsumerGroupMetadata groupMetadata, TimeSpan timeout);
}

public interface IKafkaProducerConsumerFactory
{
    Task<IProducer<string, byte[]>> GetProducerAsync();
    void SetKeyvaultClient(KeyvaultClient keyvaultClient);

    Task<IConsumer<string, byte[]>> GetConsumerAsync();
    //void SetKeyvaultClient(KeyvaultClient keyvaultClient);
}

//-------------------------------------------------------------------------------------------------------------------
Creating Producer Client:
public async Task<IProducer<string, byte[]>> GetProducerAsync()
{
    if (_keyvaultClient == null)
    {
        throw new InvalidOperationException("KeyVaultClient has not been set.");
    }
    if (_producer == null)
    {
        var confCreds = await _keyvaultClient.GetConfluentCredentialsAsync(_ccKafkaUser, _ccKafkaSecName).ConfigureAwait(false);

        var config = new ProducerConfig
        {
            SecurityProtocol = SecurityProtocol.SaslSsl,
            SaslMechanism = SaslMechanism.Plain,
            BootstrapServers = Environment.GetEnvironmentVariable("BOOTSTRAP_SERVERS"),
            SaslUsername = confCreds.Item1.Value,
            SaslPassword = confCreds.Item2.Value
        };

        _producer = new ProducerBuilder<string, byte[]>(config).Build();
    }
    return _producer;
}


var producer = await _producerFactory.GetProducerAsync();
var message = new Message<string, byte[]>()
{
    Key = consumeResult.Message.Key,
    Value = consumeResult.Message.Value
};
producer.Produce(_testScenarioExecuteRequestedPoisonTopic, message);

//----------------------------------------------------------------------------------------------------------------
public class KafkaTestRequest
{
    public string Topic { get; set; }

    //[YamlMember(Alias = "Message", ApplyNamingConventions = false)]
    public string Produce { get; set; }
    public object Headers { get; set; }

    public IDictionary<string, string> ProducerConfig { get; set; }

    //copy constructor
    public KafkaTestRequest(KafkaTestRequest request)
    {
        Topic = request?.Topic;
        Produce = request?.Produce;
        Headers = request?.Headers;
        ProducerConfig = request?.ProducerConfig;
    }
    public KafkaTestRequest(string topicName, string messagePayload, IDictionary<string, string> config)
    {
        Topic = topicName;
        Produce = messagePayload;
        ProducerConfig = config;
    }
    public KafkaTestRequest() { }
}
//---------------------------------------------------------------------------------------------------------------------------------
var configDict = requestPayload.Request.Kafka.ProducerConfig;
var prodConfig = new ProducerConfig
{
    BootstrapServers = configDict["BootstrapServers"],
    SecurityProtocol = SecurityProtocol.SaslSsl,
    SaslUsername = configDict["SaslUsername"],
    SaslPassword = configDict["SaslPassword"],
    SaslMechanism = SaslMechanism.Plain,
    Debug = "All",
};

using var kafkaProducer = new ProducerBuilder<string, byte[]>(prodConfig).Build();

var topicPartition = new TopicPartition(request.Kafka.Topic, 1);
_logger.LogInformation($"Producing Message to {topicPartition.Topic} {topicPartition.Partition}  :  {request.Kafka.Produce}");
var messageHeaders = new Headers();
if (request.Kafka.Headers != null)
{
    var headersDictionary = JsonSerializer.Deserialize<Dictionary<string, string>>(request.Kafka.Headers.ToString());
    foreach (var (k, v) in headersDictionary)
    {
        messageHeaders.Add(k, Encoding.UTF8.GetBytes(v));
    }
}
var timestamp = DateTime.UtcNow;
var stopwatch = new Stopwatch();
stopwatch.Start();
var response = await _producer.ProduceAsync(request.Kafka.Topic,
    new Message<string, byte[]>
    {
        Headers = messageHeaders,
        Value = Encoding.UTF8.GetBytes(request.Kafka.Produce)
    })
    .ConfigureAwait(false);

//-------------------------------------------------------------------------------------------------------------

consumer Snippet:
var consumer = await _consumerFactory.GetConsumerAsync();
public async Task<IConsumer<string, byte[]>> GetConsumerAsync()
{
    if (_keyvaultClient == null)
    {
        throw new InvalidOperationException("KeyVaultClient has not been set.");
    }
    var confCreds = await _keyvaultClient.GetConfluentCredentialsAsync(_ccKafkaUser, _ccKafkaSecName).ConfigureAwait(false);

    var config = new ConsumerConfig()
    {
        GroupId = Environment.GetEnvironmentVariable("KAFKA_GROUP_ID"),
        BootstrapServers = Environment.GetEnvironmentVariable("BOOTSTRAP_SERVERS"),
        SaslUsername = confCreds.Item1.Value,
        SaslPassword = confCreds.Item2.Value,
        AutoOffsetReset = AutoOffsetReset.Latest,
        SaslMechanism = SaslMechanism.Plain,
        SecurityProtocol = SecurityProtocol.SaslSsl
    };
    _consumer = new ConsumerBuilder<string, byte[]>(config).Build();
    return _consumer;
}

var consumeResult = consumer.Consume(cancellationToken);
var consumedEvent = consumeResult.Message.Value;
var messageFromBytes = Encoding.UTF8.GetString(consumedEvent);
_logger.Information(
    "Message consumed partition: {ConsumeResultValue}, offset: {ConsumeResultOffset}", consumeResult.Partition.Value, consumeResult.Offset);
_logger.Information("Consumed Message - Value : {MessageValue}, Key : {MessageKey}", messageFromBytes, consumeResult.Message.Key);

cloudEvent = ConvertToCloudEvent(consumeResult);
private static CloudEvent ConvertToCloudEvent(ConsumeResult<string, byte[]> consumeResult)
{
    if (consumeResult.Message.IsCloudEvent())
    {
        return consumeResult.Message.ToCloudEvent(new JsonEventFormatter());
    }
    _logger.Information("Consumed Non-Cloud Event Message From Kafka.");
    _logger.Error("Non-Cloud Event Consumed : {MessageValue}", Encoding.UTF8.GetString(consumeResult.Message.Value));
    return null;
}
cloudEvent.Type.Equals(Constants.CloudEventTypes.virtualdeviceEventType)

//Consumer 
//------------------------------------------------------------------------------------------------------------------------\
        public static readonly ConsumerConfig ConsumerConfig = new()
        {
            BootstrapServers = BootStrapServers,
            GroupId = ConsumerGroupId,
            SaslUsername = SaslUsername,
            SaslPassword = SaslPassword,
            SecurityProtocol = SecurityProtocol.SaslSsl,
            SaslMechanism = SaslMechanism.Plain,
            AutoOffsetReset = AutoOffsetReset.Latest,
        };
objectContainer.RegisterInstanceAs(TestConsumerFactory.GetTestConsumer(
    objectContainer,
   new ConsumerBuilder<string, byte[]>(options.ConsumerConfig)
    .SetValueDeserializer(Deserializers.ByteArray)
    .Build(), options.Topics, consumerName: options.ConsumerName));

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