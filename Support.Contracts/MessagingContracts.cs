namespace Support.Contracts;

public static class MessagingNames
{
    public const string TicketProcessingQueue = "support.ticket.jobs";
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

public sealed record TicketAcceptedResponse(
    int TicketId,
    string Status,
    string StatusUrl);

public sealed record TicketProcessingStatusResponse(
    int TicketId,
    string Status);
