using System.Collections.Concurrent;
using System.Globalization;
using System.Text;
using System.Text.Json;
using Grpc.Core;
using Grpc.Net.Client;
using Microsoft.AspNetCore.SignalR;
using RabbitMQ.Client;
using Support.Contracts;
using System.Reflection.Metadata.Ecma335;

var builder = WebApplication.CreateBuilder(args);
//Them SignalR
builder.Services.AddSignalR();

// Đăng ký GrpcChannel và AssignmentServiceClient dạng Singleton
builder.Services.AddSingleton(_ => GrpcChannel.ForAddress("http://localhost:5101"));
builder.Services.AddSingleton(sp =>
    new Support.Grpc.AssignmentService.AssignmentServiceClient(sp.GetRequiredService<GrpcChannel>()));

// Đăng ký store và RabbitMqPublisher cho xử lý bất đồng bộ (Chương 6)
builder.Services.AddSingleton<TicketProcessingStore>();
builder.Services.AddSingleton<RabbitMqPublisher>();

// Cho phép Client.Web (trình duyệt) gọi REST, GraphQL và kết nối SignalR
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

var tickets = new List<TicketDto>
{
    new(1, "user1", "Lỗi không đăng nhập được", "High", null, TicketStatus.New),
    new(2, "user2", "Cần hướng dẫn thanh toán", "Medium", "support_team_A", TicketStatus.Assigned)
};

var ticketsLock = new object();
var graphqlExecutor = new SimpleGraphqlExecutor(tickets, ticketsLock);

app.MapGet("/", () => new
{
    Service = "Support API",
    Status = "Running"
});


app.MapGet("api/tickets", () =>
{
    lock (ticketsLock) { return tickets; }
});

app.MapGet("api/tickets/{id:int}", (int id) =>
{
    lock (ticketsLock)
    {
        var ticket = tickets.FirstOrDefault(t => t.Id == id);
        return ticket is not null
            ? Results.Ok(ticket)
            : Results.NotFound(new ApiError("TICKET_NOT_FOUND", "Không tìm thấy yêu cầu hỗ trợ"));
    }
});


app.MapGet("api/users/{userId}/tickets", (String userId) =>
{
    lock (ticketsLock)
    {
        var userTickets = tickets.Where(t => t.SenderId == userId).ToList();
        return userTickets is not null
            ? Results.Ok(userTickets)
            : Results.NotFound(new ApiError("USER_NOT_FOUND", "Không tìm thấy người dùng"));
    }
});

app.MapPost("/api/tickets", (
    CreateTicketRequest req,
    IHubContext<TicketHub> hubContext,
    Support.Grpc.AssignmentService.AssignmentServiceClient assignmentClient,
    IHostApplicationLifetime lifetime) =>
{
    if (string.IsNullOrWhiteSpace(req.Content) || string.IsNullOrWhiteSpace(req.SenderId))
        return Results.BadRequest(new ApiError("INVALID_TICKET", "Nội dung và người dùng không được để trống "));

    TicketDto newTicket;

    lock (ticketsLock)
    {
        var newId = tickets.Any() ? tickets.Max(t => t.Id) + 1 : 1;
        newTicket = new TicketDto(newId, req.SenderId, req.Content, req.Priority, null, TicketStatus.New);
        tickets.Add(newTicket);
    }

    _ = SimulateAssignmentAsync(
        newTicket,
        tickets,
        ticketsLock,
        hubContext,
        assignmentClient,
        lifetime.ApplicationStopping);

    return Results.Created($"api/tickets/{newTicket.Id}", newTicket);
});

app.MapPatch("/api/tickets/{id:int}/status", async (int id, UpdateTicketStatusRequest req, IHubContext<TicketHub> hubContext) =>
{
    var updated = await UpdateTicketStateAsync(id,req.Status,null,tickets,ticketsLock, hubContext);
    return updated is not null ? Results.Ok(updated) : Results.NotFound(new ApiError("TICKET_NOT_FOUND", "Không tìm thấy yêu cầu hỗ trợ."));
});

app.MapPost("/api/tickets/async", async (
    SubmitAsyncTicketRequest request,
    TicketProcessingStore store,
    RabbitMqPublisher publisher,
    CancellationToken cancellationToken) =>
{
    if (string.IsNullOrWhiteSpace(request.Content) || string.IsNullOrWhiteSpace(request.SenderId))
        return Results.BadRequest(new ApiError("INVALID_TICKET", "Nội dung và người dùng không được để trống "));

    var ticketId = store.CreateProcessingTicket();

    var job = new TicketJobMessage(
        ticketId,
        request.SenderId,
        request.Content,
        string.IsNullOrWhiteSpace(request.Priority) ? "Normal" : request.Priority,
        DateTimeOffset.UtcNow);

    await publisher.PublishAsync(job, cancellationToken);

    return Results.Accepted(
        $"/api/tickets/async/{ticketId}",
        new TicketAcceptedResponse(
            ticketId,
            "Processing",
            $"/api/tickets/async/{ticketId}"));
});

app.MapGet("/api/tickets/async/{ticketId:int}", (
    int ticketId,
    TicketProcessingStore store) =>
{
    var status = store.GetStatus(ticketId);

    return status is null
        ? Results.NotFound()
        : Results.Ok(new TicketProcessingStatusResponse(ticketId, status));
});

// Điểm cuối GraphQL (Chương 4) - cho phép client chọn trường dữ liệu cần lấy
app.MapPost("/graphql", (GraphqlRequest request) =>
{
    var response = graphqlExecutor.Execute(request.Query);
    return response.HasErrors
        ? Results.BadRequest(response)
        : Results.Ok(response);
});

app.MapHub<TicketHub>("/hub/tickets");

app.Run();

static async Task SimulateAssignmentAsync(
    TicketDto ticket,
    List<TicketDto> tickets,
    object ticketsLock,
    IHubContext<TicketHub> hubContext,
    Support.Grpc.AssignmentService.AssignmentServiceClient assignmentClient,
    CancellationToken cancellationToken)
{
    await Task.Delay(1500, cancellationToken);

    string assignee;
    try
    {
        var reply = await assignmentClient.AssignTicketAsync(
            new Support.Grpc.AssignTicketRequest
            {
                TicketId = ticket.Id,
                SenderId = ticket.SenderId ?? string.Empty,
                Content = ticket.Content ?? string.Empty,
                Priority = ticket.Priority ?? string.Empty
            },
            deadline: DateTime.UtcNow.AddSeconds(5),
            cancellationToken: cancellationToken);

        assignee = reply.Assignee;
        Console.WriteLine($"[gRPC] Ticket #{reply.TicketId} -> {reply.Assignee} ({reply.Processor}): {reply.Note}");
    }
    catch (RpcException ex)
    {
        Console.WriteLine($"[gRPC Error] Ticket #{ticket.Id} | StatusCode={ex.StatusCode} | Detail={ex.Status.Detail}");
        return;
    }

    await UpdateTicketStateAsync(ticket.Id, TicketStatus.Assigned, assignee, tickets, ticketsLock, hubContext);
    await Task.Delay(2000, cancellationToken);
    await UpdateTicketStateAsync(ticket.Id, TicketStatus.InProgress, null, tickets, ticketsLock, hubContext);
}

static async Task<TicketDto?> UpdateTicketStateAsync(int ticketId,TicketStatus newStatus, string? newAssignee, List<TicketDto> tickets, object ticketsLock,IHubContext<TicketHub> hubContext)
{
    TicketDto? updatedTicket = null;
    lock (ticketsLock)
    {
        var index = tickets.FindIndex(t=>t.Id==ticketId);
        if(index>=0)
        {
            var current = tickets[index];
            updatedTicket = current with
            {
                Status = newStatus,
                Assignee = newAssignee ?? current.Assignee
            };
            tickets[index] = updatedTicket;
        }
    }

    if (updatedTicket is null)
        return null;

    var notification = new TicketStatusMessage(
        updatedTicket.Id,
        updatedTicket.Status,
        updatedTicket.Assignee,
        DateTimeOffset.UtcNow);

    await hubContext.Clients
        .Group(TicketGroups.ForTicket(ticketId))
        .SendAsync("TicketStatusChanges", notification);
    return updatedTicket;
}

sealed class TicketHub : Hub
{
    public Task WatchTicket(int ticketId)
    {
        return Groups.AddToGroupAsync(Context.ConnectionId, TicketGroups.ForTicket(ticketId));
    }

    public override Task OnConnectedAsync()
    {
        Console.WriteLine($"[SignalR] Client kết nối: {Context.ConnectionId[..8]}");
        return base.OnConnectedAsync();
    }

    public override Task OnDisconnectedAsync(Exception? exception)
    {
        Console.WriteLine($"[SignalR] Client ngắt kết nối: {Context.ConnectionId[..8]}");
        return base.OnDisconnectedAsync(exception);
    }
}

static class TicketGroups
{
    public static string ForTicket(int ticketId) => $"ticker:{ticketId}";
}

public enum TicketStatus { New, Assigned, InProgress, Resolved }

public record TicketDto(int Id, string SenderId, string Content, string Priority, string? Assignee, TicketStatus Status);
public record CreateTicketRequest(string SenderId, string Content, string Priority);
public record UpdateTicketStatusRequest(TicketStatus Status);
public record TicketStatusMessage(int TicketId, TicketStatus Status, string? Assignee, DateTimeOffset UpdatedAt);
public record ApiError(string Code, string Message);

public sealed class TicketProcessingStore
{
    private int _nextTicketId = 1000;
    private readonly ConcurrentDictionary<int, string> _statuses = new();

    public int CreateProcessingTicket()
    {
        var ticketId = Interlocked.Increment(ref _nextTicketId);
        _statuses[ticketId] = "Processing";
        return ticketId;
    }

    public string? GetStatus(int ticketId) =>
        _statuses.GetValueOrDefault(ticketId);
}

public sealed class RabbitMqPublisher(IConfiguration configuration)
{
    private readonly string _hostName =
        configuration["RabbitMq:HostName"] ?? "localhost";

    public async Task PublishAsync(
        TicketJobMessage job,
        CancellationToken cancellationToken)
    {
        var factory = new ConnectionFactory { HostName = _hostName };

        await using var connection =
            await factory.CreateConnectionAsync(cancellationToken);
        await using var channel =
            await connection.CreateChannelAsync(cancellationToken: cancellationToken);

        await channel.QueueDeclareAsync(
            queue: MessagingNames.TicketProcessingQueue,
            durable: true,
            exclusive: false,
            autoDelete: false,
            arguments: null,
            cancellationToken: cancellationToken);

        var body = Encoding.UTF8.GetBytes(JsonSerializer.Serialize(job));
        var properties = new BasicProperties
        {
            ContentType = "application/json",
            MessageId = job.TicketId.ToString(CultureInfo.InvariantCulture),
            Persistent = true
        };

        await channel.BasicPublishAsync(
            exchange: string.Empty,
            routingKey: MessagingNames.TicketProcessingQueue,
            mandatory: false,
            basicProperties: properties,
            body: body,
            cancellationToken: cancellationToken);
    }
}