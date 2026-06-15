using System.Text.Json;
using Confluent.Kafka;

const string bootstrapServers = "localhost:30092";
const string defaultTopic = "order.placed";

var kafkaBootstrapServers = Environment.GetEnvironmentVariable("KAFKA_BOOTSTRAP_SERVERS") ?? bootstrapServers;
var orderTopic = Environment.GetEnvironmentVariable("ORDER_TOPIC") ?? defaultTopic;

var producerConfig = new ProducerConfig
{
    BootstrapServers = kafkaBootstrapServers,
    Acks = Acks.All,
    LingerMs = 5,
    BatchNumMessages = 100,
    EnableIdempotence = true,
    MessageSendMaxRetries = 3,
    SocketKeepaliveEnable = true
};

using var producer = new ProducerBuilder<string, string>(producerConfig).Build();

Console.WriteLine($"[OrderProducer] Started. Sending to topic '{orderTopic}' using Kafka '{kafkaBootstrapServers}'");

var cts = new CancellationTokenSource();
Console.CancelKeyPress += (_, e) =>
{
    Console.WriteLine("Shutting down OrderProducer...");
    e.Cancel = true;
    cts.Cancel();
};

var orderId = 1;
while (!cts.Token.IsCancellationRequested)
{
    var orderEvent = new
    {
        orderId = orderId++,
        customerId = Guid.NewGuid().ToString("N"),
        amount = new Random().Next(20, 200),
        createdAt = DateTime.UtcNow
    };

    var key = orderEvent.orderId.ToString();
    var value = JsonSerializer.Serialize(orderEvent);

    try
    {
        // TODO: Consider whether using orderId as the partition key is the best choice for your partitioning strategy.
        var message = new Message<string, string> { Key = key, Value = value };
        var deliveryReport = await producer.ProduceAsync(orderTopic, message, cts.Token);
        Console.WriteLine($"Produced order.placed event for order {orderEvent.orderId} to partition {deliveryReport.Partition} at offset {deliveryReport.Offset}");
    }
    catch (ProduceException<string, string> ex)
    {
        Console.WriteLine($"[ERROR] Failed to produce order event: {ex.Error.Reason}");
        // TODO: Add retry, dead-letter, or backoff policies for production-grade failure handling.
    }

    await Task.Delay(TimeSpan.FromSeconds(2), cts.Token);
}
