using System.Text.Json;
using Confluent.Kafka;

const string bootstrapServers = "localhost:30092";
const string orderTopic = "order.placed";
const string paymentSuccessTopic = "payment.succeeded";
const string paymentFailedTopic = "payment.failed";

var kafkaBootstrapServers = Environment.GetEnvironmentVariable("KAFKA_BOOTSTRAP_SERVERS") ?? bootstrapServers;
var inputTopic = Environment.GetEnvironmentVariable("ORDER_TOPIC") ?? orderTopic;
var successTopic = Environment.GetEnvironmentVariable("PAYMENT_SUCCESS_TOPIC") ?? paymentSuccessTopic;
var failedTopic = Environment.GetEnvironmentVariable("PAYMENT_FAILED_TOPIC") ?? paymentFailedTopic;

//TODO: Add more configurations for better performance and reliability. 
var consumerConfig = new ConsumerConfig
{
    BootstrapServers = kafkaBootstrapServers,
    GroupId = "payment-processor-group",
    AutoOffsetReset = AutoOffsetReset.Earliest,
    EnableAutoCommit = false,
    AllowAutoCreateTopics = true
};

//TODO: Add more configurations for better performance and reliability.
var producerConfig = new ProducerConfig
{
    BootstrapServers = kafkaBootstrapServers,
    Acks = Acks.All,
    EnableIdempotence = true,
    MessageSendMaxRetries = 5,
    LingerMs = 10,
    BatchNumMessages = 200
};

using var consumer = new ConsumerBuilder<string, string>(consumerConfig).Build();
using var producer = new ProducerBuilder<string, string>(producerConfig).Build();
consumer.Subscribe(inputTopic);

Console.WriteLine($"[PaymentsProcessor] Listening to '{inputTopic}' and producing to '{successTopic}' or '{failedTopic}'");

try
{
    while (true)
    {
        try
        {
            var consumed = consumer.Consume(CancellationToken.None);
            Console.WriteLine($"Consumed order.placed event. Key={consumed.Message.Key}, Partition={consumed.Partition}, Offset={consumed.Offset}");

            var paymentResult = SimulatePayment(consumed.Message.Key, consumed.Message.Value);
            var targetTopic = paymentResult.IsSuccess ? successTopic : failedTopic;
            var payload = JsonSerializer.Serialize(paymentResult);
            var message = new Message<string, string> { Key = paymentResult.OrderId, Value = payload };

            var delivery = await producer.ProduceAsync(targetTopic, message);
            Console.WriteLine($"Produced {targetTopic} for order {paymentResult.OrderId} to partition {delivery.Partition}");

            // TODO: Decide whether to use manual offset commit after producing or to use transactional semantics.
            consumer.Commit(consumed);
        }
        catch (ConsumeException ex)
        {
            Console.WriteLine($"[ERROR] Consume failure: {ex.Error.Reason}");
        }
        catch (ProduceException<string, string> ex)
        {
            Console.WriteLine($"[ERROR] Produce failure: {ex.Error.Reason}");
            // TODO: Add retry/backoff or send the failed payment event to a dead-letter topic.
        }
    }
}
finally
{
    consumer.Close();
}

PaymentResult SimulatePayment(string? key, string payload)
{
    
    var success = new Random().NextDouble() > 0.5;
    var orderId = key ?? Guid.NewGuid().ToString();

    return new PaymentResult
    {
        OrderId = orderId,
        Amount = 0, // TODO: deserialize the order payload and include the real amount.
        IsSuccess = success,
        ProcessedAt = DateTime.UtcNow
    };
}

internal sealed class PaymentResult
{
    public string OrderId { get; init; } = string.Empty;
    public int Amount { get; init; }
    public bool IsSuccess { get; init; }
    public DateTime ProcessedAt { get; init; }
}
