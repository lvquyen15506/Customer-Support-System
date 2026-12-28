using System.Collections.Concurrent;
using System.Text;
using System.Text.Json;
using Microsoft.AspNetCore.SignalR;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using Support.Contracts;

var builder = WebApplication.CreateBuilder(args);

builder.Services.AddSignalR();
builder.Services.AddSingleton<NotificationStore>();
builder.Services.AddHostedService<RabbitMqAssignedEventSubscriber>();

// Cho phép Client.Web kết nối REST và SignalR Hub của Notification.Api
builder.Services.AddCors(options =>
{
    options.AddDefaultPolicy(policy =>
        policy.AllowAnyHeader()
              .AllowAnyMethod()
              .SetIsOriginAllowed(_ => true)
              .AllowCredentials());
});

var app = builder.Build();
app.UseCors();

app.MapGet("/", () => Results.Ok(new
{
    service = "Notification.Api",
    status = "running"
}));

app.MapGet("/api/tickets/{ticketId:int}/notifications", (
    int ticketId,
    NotificationStore store) =>
{
    var message = store.Get(ticketId);

    return message is null
        ? Results.NotFound()
        : Results.Ok(message);
});

app.MapGet("/api/notifications", (NotificationStore store) =>
    Results.Ok(store.GetAll()));

app.MapHub<NotificationHub>("/hubs/tickets");

app.Run();

public sealed class NotificationHub : Hub
{
    public Task WatchTicket(string ticketId)
    {
        return Groups.AddToGroupAsync(
            Context.ConnectionId,
            NotificationGroups.ForTicket(ticketId));
    }
}

public static class NotificationGroups
{
    public static string ForTicket(int ticketId) =>
        ForTicket(ticketId.ToString());

    public static string ForTicket(string ticketId) =>
        $"ticket:{ticketId}";
}

public sealed class NotificationStore
{
    private readonly ConcurrentDictionary<int, TicketNotification> _items = new();

    public void Save(TicketAssignedEvent assignedEvent)
    {
        var notification = new TicketNotification(
            assignedEvent.TicketId,
            assignedEvent.SenderId,
            assignedEvent.Assignee,
            assignedEvent.Priority,
            assignedEvent.Note,
            assignedEvent.Status,
            assignedEvent.AssignedAt);

        _items[assignedEvent.TicketId] = notification;
    }

    public TicketNotification? Get(int ticketId) =>
        _items.GetValueOrDefault(ticketId);

    public IReadOnlyCollection<TicketNotification> GetAll() =>
        _items.Values.OrderByDescending(x => x.AssignedAt).ToArray();
}

public sealed class RabbitMqAssignedEventSubscriber(
    IConfiguration configuration,
    NotificationStore store,
    IHubContext<NotificationHub> hubContext,
    ILogger<RabbitMqAssignedEventSubscriber> logger) : BackgroundService
{
    private readonly string _hostName =
        configuration["RabbitMq:HostName"] ?? "localhost";
    private readonly string _userName =
        configuration["RabbitMq:UserName"] ?? "guest";
    private readonly string _password =
        configuration["RabbitMq:Password"] ?? "guest";
    private readonly ConcurrentDictionary<string, byte> _processedEventKeys = new();

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var factory = new ConnectionFactory
        {
            HostName = _hostName,
            UserName = _userName,
            Password = _password
        };

        await using var connection =
            await factory.CreateConnectionAsync(stoppingToken);
        await using var channel =
            await connection.CreateChannelAsync(cancellationToken: stoppingToken);

        await channel.ExchangeDeclareAsync(
            exchange: MessagingNames.TicketEventsExchange,
            type: ExchangeType.Topic,
            durable: true,
            autoDelete: false,
            cancellationToken: stoppingToken);

        await channel.QueueDeclareAsync(
            queue: MessagingNames.NotificationQueue,
            durable: true,
            exclusive: false,
            autoDelete: false,
            arguments: null,
            cancellationToken: stoppingToken);

        await channel.QueueBindAsync(
            queue: MessagingNames.NotificationQueue,
            exchange: MessagingNames.TicketEventsExchange,
            routingKey: MessagingNames.TicketAssignedRoutingKey,
            cancellationToken: stoppingToken);

        var consumer = new AsyncEventingBasicConsumer(channel);

        consumer.ReceivedAsync += async (_, eventArgs) =>
        {
            var json = Encoding.UTF8.GetString(eventArgs.Body.Span);
            var assignedEvent = JsonSerializer.Deserialize<TicketAssignedEvent>(json);

            if (assignedEvent is null)
            {
                await channel.BasicNackAsync(
                    eventArgs.DeliveryTag,
                    multiple: false,
                    requeue: false,
                    cancellationToken: stoppingToken);
                return;
            }

            var eventKey = eventArgs.BasicProperties.MessageId
                ?? $"{assignedEvent.TicketId}:{assignedEvent.AssignedAt.ToUnixTimeMilliseconds()}";

            if (!_processedEventKeys.TryAdd(eventKey, 0))
            {
                logger.LogInformation("Bo qua su kien trung lap cho ticket {TicketId}", assignedEvent.TicketId);
                await channel.BasicAckAsync(
                    eventArgs.DeliveryTag,
                    multiple: false,
                    cancellationToken: stoppingToken);
                return;
            }

            store.Save(assignedEvent);

            var notification = new TicketNotification(
                assignedEvent.TicketId,
                assignedEvent.SenderId,
                assignedEvent.Assignee,
                assignedEvent.Priority,
                assignedEvent.Note,
                assignedEvent.Status,
                assignedEvent.AssignedAt);

            await hubContext.Clients
                .Group(NotificationGroups.ForTicket(assignedEvent.TicketId))
                .SendAsync("TicketAssigned", notification, stoppingToken);

            logger.LogInformation(
                "Da gui thong bao SignalR cho ticket {TicketId} -> {Assignee}",
                assignedEvent.TicketId,
                assignedEvent.Assignee);

            await channel.BasicAckAsync(
                eventArgs.DeliveryTag,
                multiple: false,
                cancellationToken: stoppingToken);
        };

        await channel.BasicConsumeAsync(
            queue: MessagingNames.NotificationQueue,
            autoAck: false,
            consumer: consumer,
            cancellationToken: stoppingToken);

        logger.LogInformation(
            "Notification.Api dang nghe event {RoutingKey} tren exchange {Exchange}",
            MessagingNames.TicketAssignedRoutingKey,
            MessagingNames.TicketEventsExchange);

        await Task.Delay(Timeout.InfiniteTimeSpan, stoppingToken);
    }
}

public sealed record TicketNotification(
    int TicketId,
    string SenderId,
    string Assignee,
    string Priority,
    string Note,
    string Status,
    DateTimeOffset AssignedAt);
