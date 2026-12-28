namespace Support.Contracts;

public static class MessagingNames
{
    public const string TicketProcessingQueue = "support.ticket.jobs";
    public const string TicketEventsExchange = "support.ticket.events";
    public const string TicketAssignedRoutingKey = "ticket.assigned";
    public const string NotificationQueue = "support.notifications.ticket-assigned";
}

public sealed record SubmitAsyncTicketRequest(
    string SenderId,
    string Content,
    string Priority);

public sealed record TicketJobMessage(
    int TicketId,
    string SenderId,
    string Content,
    string Priority,
    DateTimeOffset SubmittedAt);

public sealed record TicketAssignedEvent(
    int TicketId,
    string SenderId,
    string Assignee,
    string Priority,
    string Note,
    string Status,
    DateTimeOffset AssignedAt);

public sealed record TicketAcceptedResponse(
    int TicketId,
    string Status,
    string StatusUrl);

public sealed record TicketProcessingStatusResponse(
    int TicketId,
    string Status);
