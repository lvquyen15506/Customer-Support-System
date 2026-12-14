using Grpc.Core;
using Support.Grpc;

namespace Assignment.GrpcService.Services;

public sealed class TicketAssignmentService : Support.Grpc.AssignmentService.AssignmentServiceBase
{
    public override Task<AssignTicketReply> AssignTicket(
        AssignTicketRequest request,
        ServerCallContext context)
    {
        if (string.IsNullOrWhiteSpace(request.Content))
        {
            throw new RpcException(new Status(
                StatusCode.InvalidArgument,
                "Nội dung ticket không được để trống."));
        }

        var assignee = request.Priority.Equals("High", StringComparison.OrdinalIgnoreCase)
            ? "support_team_VIP"
            : "support_team_General";

        var note = assignee == "support_team_VIP"
            ? "Ưu tiên cao - chuyển trực tiếp cho nhóm VIP."
            : "Chuyển cho nhóm hỗ trợ thông thường.";

        return Task.FromResult(new AssignTicketReply
        {
            TicketId = request.TicketId,
            Assignee = assignee,
            Note = note,
            Processor = "Assignment.GrpcService"
        });
    }
}
