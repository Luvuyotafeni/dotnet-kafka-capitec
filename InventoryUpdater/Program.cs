using Confluent.Kafka;

const string bootstrapServers = "localhost:30092";
const string successTopic = "payment.succeeded";

var kafkaBootstrapServers = Environment.GetEnvironmentVariable("KAFKA_BOOTSTRAP_SERVERS") ?? bootstrapServers;
var inputTopic = Environment.GetEnvironmentVariable("PAYMENT_SUCCESS_TOPIC") ?? successTopic;

var consumerConfig = new ConsumerConfig
{
    BootstrapServers = kafkaBootstrapServers,
    GroupId = "inventory-updater-group",
    AutoOffsetReset = AutoOffsetReset.Earliest,
    EnableAutoCommit = true,
    AllowAutoCreateTopics = true
};

using var consumer = new ConsumerBuilder<string, string>(consumerConfig).Build();
consumer.Subscribe(inputTopic);

Console.WriteLine($"[InventoryUpdater] Listening to '{inputTopic}' using Kafka '{kafkaBootstrapServers}'");

try
{
    while (true)
    {
        try
        {
            var consumed = consumer.Consume(CancellationToken.None);
            if (consumed.Message is null)
            {
                continue;
            }

            // TODO: Add idempotency checks for duplicate payment.succeeded events before updating inventory.
            Console.WriteLine($"Inventory updated for order {consumed.Message.Key}. Payload: {consumed.Message.Value}");

            // TODO: Add metrics, retry policies, or dead-letter logic for inventory processing failures.
        }
        catch (ConsumeException ex)
        {
            Console.WriteLine($"[ERROR] Failed to consume payment event: {ex.Error.Reason}");
        }
    }
}
finally
{
    consumer.Close();
}
