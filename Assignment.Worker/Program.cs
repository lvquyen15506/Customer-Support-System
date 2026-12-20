using System.Text;
using System.Text.Json;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using Support.Contracts;

var rabbitMqHostName = Environment.GetEnvironmentVariable("RabbitMq__HostName")
    ?? "localhost";

var factory = new ConnectionFactory { HostName = rabbitMqHostName };

await using var connection = await factory.CreateConnectionAsync();
await using var channel = await connection.CreateChannelAsync();

await channel.QueueDeclareAsync(
    queue: MessagingNames.TicketProcessingQueue,
    durable: true,
    exclusive: false,
    autoDelete: false,
    arguments: null);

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
    await Task.Delay(TimeSpan.FromSeconds(2));

    Console.WriteLine(
        $"Da phan cong ticket {job.TicketId}: assignee={assignee}, priority={job.Priority}, sender={job.SenderId}");

    await channel.BasicAckAsync(
        eventArgs.DeliveryTag,
        multiple: false);
};

await channel.BasicConsumeAsync(
    queue: MessagingNames.TicketProcessingQueue,
    autoAck: false,
    consumer: consumer);

Console.WriteLine($"Assignment.Worker dang lang nghe hang doi {MessagingNames.TicketProcessingQueue}.");
Console.WriteLine("Nhan Ctrl+C de dung worker.");

await Task.Delay(Timeout.InfiniteTimeSpan);

static string AssignTeam(string priority) =>
    priority.Equals("High", StringComparison.OrdinalIgnoreCase)
        ? "support_team_VIP"
        : "support_team_General";
