using System.Diagnostics;
using System.Net.Sockets;
using Grpc.Core;
using Grpc.Net.Client;
using Support.Grpc;

var webRoot = Directory.Exists(Path.Combine(Directory.GetCurrentDirectory(), "wwwroot"))
    ? Path.Combine(Directory.GetCurrentDirectory(), "wwwroot")
    : Directory.Exists(Path.Combine(AppContext.BaseDirectory, "wwwroot"))
        ? Path.Combine(AppContext.BaseDirectory, "wwwroot")
        : Path.GetFullPath(Path.Combine(AppContext.BaseDirectory, "..", "..", "..", "wwwroot"));

var builder = WebApplication.CreateBuilder(new WebApplicationOptions
{
    Args = args,
    WebRootPath = webRoot
});
builder.Services.AddHttpClient();

var app = builder.Build();

app.UseDefaultFiles();
app.UseStaticFiles();

// Kiểm tra nhanh trạng thái Api, Assignment.GrpcService, Notification.Api và RabbitMQ
app.MapGet("/helper/health", async (
    string? apiUrl,
    string? grpcUrl,
    string? notifyUrl,
    IHttpClientFactory httpClientFactory) =>
{
    var targetApi = string.IsNullOrWhiteSpace(apiUrl) ? "http://localhost:3000" : apiUrl.TrimEnd('/');
    var targetGrpc = string.IsNullOrWhiteSpace(grpcUrl) ? "http://localhost:5101" : grpcUrl.TrimEnd('/');
    var targetNotify = string.IsNullOrWhiteSpace(notifyUrl) ? "http://localhost:5300" : notifyUrl.TrimEnd('/');

    var apiTask = CheckHttpAsync(httpClientFactory.CreateClient(), targetApi);
    var grpcTask = CheckTcpFromUriAsync(targetGrpc, 5101);
    var notifyTask = CheckHttpAsync(httpClientFactory.CreateClient(), targetNotify);
    var rabbitTask = CheckTcpAsync("127.0.0.1", 5672);

    await Task.WhenAll(apiTask, grpcTask, notifyTask, rabbitTask);

    return Results.Ok(new
    {
        api = apiTask.Result,
        grpc = grpcTask.Result,
        notification = notifyTask.Result,
        rabbitmq = rabbitTask.Result
    });
});

// Gọi trực tiếp Assignment.GrpcService để minh họa các kịch bản Bài 5
app.MapPost("/helper/grpc-test", async (GrpcTestRequest request) =>
{
    var targetGrpc = string.IsNullOrWhiteSpace(request.GrpcUrl)
        ? "http://localhost:5101"
        : request.GrpcUrl.TrimEnd('/');

    var sw = Stopwatch.StartNew();

    try
    {
        using var channel = GrpcChannel.ForAddress(targetGrpc);
        var client = new AssignmentService.AssignmentServiceClient(channel);

        using var cts = new CancellationTokenSource();
        if (request.SimulateCancel)
        {
            cts.Cancel();
        }

        var deadline = request.SimulateDeadlineExceeded
            ? DateTime.UtcNow.AddMilliseconds(-10)
            : DateTime.UtcNow.AddSeconds(5);

        var reply = await client.AssignTicketAsync(
            new AssignTicketRequest
            {
                TicketId = request.TicketId,
                SenderId = request.SenderId ?? string.Empty,
                Content = request.Content ?? string.Empty,
                Priority = request.Priority ?? string.Empty
            },
            deadline: deadline,
            cancellationToken: cts.Token);

        sw.Stop();
        return Results.Ok(new
        {
            ok = true,
            statusCode = "OK",
            elapsedMs = sw.ElapsedMilliseconds,
            reply = new
            {
                ticketId = reply.TicketId,
                assignee = reply.Assignee,
                note = reply.Note,
                processor = reply.Processor
            }
        });
    }
    catch (RpcException ex)
    {
        sw.Stop();
        return Results.Ok(new
        {
            ok = false,
            statusCode = ex.StatusCode.ToString(),
            detail = ex.Status.Detail,
            elapsedMs = sw.ElapsedMilliseconds
        });
    }
});

app.Run();

static async Task<bool> CheckHttpAsync(HttpClient client, string baseUrl)
{
    try
    {
        using var cts = new CancellationTokenSource(TimeSpan.FromMilliseconds(1200));
        using var response = await client.GetAsync($"{baseUrl}/", cts.Token);
        return response.IsSuccessStatusCode;
    }
    catch
    {
        return false;
    }
}

static Task<bool> CheckTcpFromUriAsync(string uriString, int fallbackPort)
{
    if (Uri.TryCreate(uriString, UriKind.Absolute, out var uri))
    {
        var host = uri.Host == "localhost" ? "127.0.0.1" : uri.Host;
        var port = uri.Port > 0 ? uri.Port : fallbackPort;
        return CheckTcpAsync(host, port);
    }

    return CheckTcpAsync("127.0.0.1", fallbackPort);
}

static async Task<bool> CheckTcpAsync(string host, int port)
{
    try
    {
        using var tcp = new TcpClient();
        using var cts = new CancellationTokenSource(TimeSpan.FromMilliseconds(800));
        await tcp.ConnectAsync(host, port, cts.Token);
        return true;
    }
    catch
    {
        return false;
    }
}

public sealed record GrpcTestRequest(
    string? GrpcUrl,
    int TicketId,
    string? SenderId,
    string? Content,
    string? Priority,
    bool SimulateDeadlineExceeded,
    bool SimulateCancel);
