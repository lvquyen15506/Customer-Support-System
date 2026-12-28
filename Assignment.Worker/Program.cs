using System.Globalization;
using System.Text;
using System.Text.Json;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using Support.Contracts;

var rabbitMqHostName = Environment.GetEnvironmentVariable("RabbitMq__HostName")
    ?? "localhost";
var rabbitMqUserName = Environment.GetEnvironmentVariable("RabbitMq__UserName")
    ?? "guest";
var rabbitMqPassword = Environment.GetEnvironmentVariable("RabbitMq__Password")
    ?? "guest";

var factory = new ConnectionFactory
{
    HostName = rabbitMqHostName,
    UserName = rabbitMqUserName,
    Password = rabbitMqPassword
};

await using var connection = await factory.CreateConnectionAsync();
await using var channel = await connection.CreateChannelAsync();

await channel.QueueDeclareAsync(
    queue: MessagingNames.TicketProcessingQueue,
    durable: true,
    exclusive: false,
    autoDelete: false,
    arguments: null);

await channel.ExchangeDeclareAsync(
    exchange: MessagingNames.TicketEventsExchange,
    type: ExchangeType.Topic,
    durable: true,
    autoDelete: false);

var consumer = new AsyncEventingBasicConsumer(channel);

consumer.ReceivedAsync += async (_, eventArgs) =>
{
    var json = Encoding.UTF8.GetString(eventArgs.Body.Span);
    var job = JsonSerializer.Deserialize<TicketJobMessage>(json);

    if (job is null)
    {
        await channel.BasicNackAsync(
            eventArgs.DeliveryTag,
            multiple: false,
            requeue: false);
        return;
    }

    var assignee = AssignTeam(job.Priority);
    var note = assignee == "support_team_VIP"
        ? "Uu tien cao - chuyen truc tiep cho nhom VIP."
        : "Chuyen cho nhom ho tro thong thuong.";

    await Task.Delay(TimeSpan.FromSeconds(2));

    var assignedEvent = new TicketAssignedEvent(
        job.TicketId,
        job.SenderId,
        assignee,
        job.Priority,
        note,
        "Assigned",
        DateTimeOffset.UtcNow);

    await PublishAssignedEventAsync(channel, assignedEvent);

    Console.WriteLine(
        $"Da phan cong ticket {job.TicketId}: assignee={assignee}. Da phat event {MessagingNames.TicketAssignedRoutingKey}.");

    await channel.BasicAckAsync(
        eventArgs.DeliveryTag,
        multiple: false);
};

await channel.BasicConsumeAsync(
    queue: MessagingNames.TicketProcessingQueue,
    autoAck: false,
    consumer: consumer);

Console.WriteLine($"Assignment.Worker dang nghe job ({MessagingNames.TicketProcessingQueue}) va se phat event {MessagingNames.TicketAssignedRoutingKey}.");
Console.WriteLine("Nhan Ctrl+C de dung worker.");

await Task.Delay(Timeout.InfiniteTimeSpan);

static async Task PublishAssignedEventAsync(
    IChannel channel,
    TicketAssignedEvent assignedEvent)
{
    var body = Encoding.UTF8.GetBytes(JsonSerializer.Serialize(assignedEvent));
    var properties = new BasicProperties
    {
        ContentType = "application/json",
        MessageId = assignedEvent.TicketId.ToString(CultureInfo.InvariantCulture),
        Type = nameof(TicketAssignedEvent),
        Persistent = true
    };

    await channel.BasicPublishAsync(
        exchange: MessagingNames.TicketEventsExchange,
        routingKey: MessagingNames.TicketAssignedRoutingKey,
        mandatory: false,
        basicProperties: properties,
        body: body);
}

static string AssignTeam(string priority) =>
    priority.Equals("High", StringComparison.OrdinalIgnoreCase)
        ? "support_team_VIP"
        : "support_team_General";
