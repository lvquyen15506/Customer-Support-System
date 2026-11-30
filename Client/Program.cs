using System.Net;
using System.Net.Http.Json;
using Microsoft.AspNetCore.SignalR.Client;

var apiBaseUrl = args.Length > 0 ? args[0].TrimEnd('/') : "http://localhost:3000";

using var http = new HttpClient
{
    BaseAddress = new Uri(apiBaseUrl)
};

// 1. Khởi tạo kết nối SignalR có tự động kết nối lại
await using var connection = new HubConnectionBuilder()
    .WithUrl($"{apiBaseUrl}/hub/tickets")
    .WithAutomaticReconnect()
    .Build();

var inProgressDone = new TaskCompletionSource();
var resolvedDone = new TaskCompletionSource();

// 2. Đăng ký handler nhận thông báo từ Server (tên phải khớp chính xác "TicketStatusChanged")
connection.On<TicketStatusMessage>("TicketStatusChanges", msg =>
{
    Console.WriteLine($"[SignalR] Ticket #{msg.TicketId} -> {msg.Status} | người xử lý: {msg.Assignee ?? "Chưa gán"} ({msg.UpdatedAt.ToLocalTime():HH:mm:ss})");
    if (msg.Status == TicketStatus.InProgress)
        inProgressDone.TrySetResult();

    if (msg.Status == TicketStatus.Resolved)
        resolvedDone.TrySetResult();
});

// Đăng ký sự kiện vòng đời kết nối
connection.Reconnecting += _ =>
{
    Console.WriteLine("[Lifecycle] Mất kết nối, đang thử kết nối lại...");
    return Task.CompletedTask;
};

connection.Closed += _ =>
{
    Console.WriteLine("[Lifecycle] Kết nối SignalR đã đóng.");
    return Task.CompletedTask;
};

// 3. Mở kết nối SignalR trước khi tạo tài nguyên
await connection.StartAsync();
Console.WriteLine($"Đã kết nối SignalR tới {apiBaseUrl}/hub/tickets\n");

// 4. Gọi REST POST để tạo yêu cầu hỗ trợ mới
var createRequest = new CreateTicketRequest(
    "khachhang_01",
    "Lỗi không thể thanh toán qua VNPay",
    "High");

var createResponse = await http.PostAsJsonAsync("/api/tickets", createRequest);
if (createResponse.StatusCode != HttpStatusCode.Created)
{
    var error = await createResponse.Content.ReadAsStringAsync();
    Console.WriteLine($"Tạo ticket thất bại ({(int)createResponse.StatusCode}): {error}");
    return;
}

var createdTicket = await createResponse.Content.ReadFromJsonAsync<TicketDto>();
if (createdTicket is null) return;

Console.WriteLine($"[REST] Đã tạo Ticket #{createdTicket.Id} | Trạng thái ban đầu: {createdTicket.Status}");

// 5. Gọi phương thức Hub để tham gia nhóm ticket:{id}
await connection.InvokeAsync("WatchTicket", createdTicket.Id);
Console.WriteLine($"Đang theo dõi Ticket #{createdTicket.Id}, chờ Worker xử lý...\n");

// Chờ tối đa 10s để nhận 2 sự kiện tự động từ Server (Assigned -> InProgress)
await Task.WhenAny(inProgressDone.Task, Task.Delay(TimeSpan.FromSeconds(10)));

// 6. Thử gọi REST PATCH để đánh dấu Resolved và xem SignalR báo ngay lập tức
Console.WriteLine("\n[REST] Gửi PATCH chuyển trạng thái sang Resolved...");
await http.PatchAsJsonAsync($"/api/tickets/{createdTicket.Id}/status", new UpdateTicketStatusRequest(TicketStatus.Resolved));

await Task.WhenAny(resolvedDone.Task, Task.Delay(TimeSpan.FromSeconds(5)));

// 7. Gọi REST GET đọc lại trạng thái cuối (REST luôn là nguồn sự thật)
var latestTicket = await http.GetFromJsonAsync<TicketDto>($"/api/tickets/{createdTicket.Id}");
Console.WriteLine($"\n[REST] Xác nhận trạng thái cuối: #{latestTicket?.Id} - {latestTicket?.Status} (Xử lý bởi: {latestTicket?.Assignee})");


public enum TicketStatus { New, Assigned, InProgress, Resolved }

public record TicketDto(int Id, string SenderId, string Content, string Priority, string? Assignee, TicketStatus Status);
public record CreateTicketRequest(string SenderId, string Content, string Priority);
public record UpdateTicketStatusRequest(TicketStatus Status);
public record ApiError(string Code, string Message);
public record TicketStatusMessage(int TicketId, TicketStatus Status, string? Assignee, DateTimeOffset UpdatedAt);