using System.Text.RegularExpressions;

sealed class SimpleGraphqlExecutor
{
    private static readonly string[] SupportedTicketFields =
    [
        "id",
        "senderId",
        "content",
        "priority",
        "assignee",
        "status"
    ];

    private readonly List<TicketDto> _tickets;
    private readonly object _ticketsLock;

    public SimpleGraphqlExecutor(List<TicketDto> tickets, object ticketsLock)
    {
        _tickets = tickets;
        _ticketsLock = ticketsLock;
    }

    public GraphqlResponse Execute(string? query)
    {
        if (string.IsNullOrWhiteSpace(query))
        {
            return GraphqlResponse.FromError("Truy van GraphQL khong duoc rong.");
        }

        var requestedFields = ParseTicketFields(query);
        if (requestedFields.Count == 0)
        {
            return GraphqlResponse.FromError(
                "Truy van can co dang: query { tickets { id content } }.");
        }

        var unsupportedFields = requestedFields
            .Except(SupportedTicketFields, StringComparer.Ordinal)
            .ToArray();

        if (unsupportedFields.Length > 0)
        {
            return GraphqlResponse.FromError(
                $"Truong khong ho tro: {string.Join(", ", unsupportedFields)}. " +
                $"Cac truong ho tro: {string.Join(", ", SupportedTicketFields)}.");
        }

        List<TicketDto> snapshot;
        lock (_ticketsLock)
        {
            snapshot = [.. _tickets];
        }

        var result = snapshot
            .Select(ticket => ShapeTicket(ticket, requestedFields))
            .ToArray();

        return GraphqlResponse.FromData(new Dictionary<string, object?>
        {
            ["tickets"] = result
        });
    }

    private static IReadOnlyList<string> ParseTicketFields(string query)
    {
        var normalized = Regex.Replace(query, @"\s+", " ");
        var match = Regex.Match(
            normalized,
            @"tickets\s*\{\s*(?<fields>[A-Za-z\s]+?)\s*\}",
            RegexOptions.IgnoreCase);

        if (!match.Success)
        {
            return [];
        }

        return match.Groups["fields"].Value
            .Split(' ', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries)
            .Distinct(StringComparer.Ordinal)
            .ToArray();
    }

    private static Dictionary<string, object?> ShapeTicket(
        TicketDto ticket,
        IReadOnlyList<string> requestedFields)
    {
        var shaped = new Dictionary<string, object?>();

        foreach (var field in requestedFields)
        {
            shaped[field] = field switch
            {
                "id" => ticket.Id,
                "senderId" => ticket.SenderId,
                "content" => ticket.Content,
                "priority" => ticket.Priority,
                "assignee" => ticket.Assignee,
                "status" => ticket.Status.ToString(),
                _ => null
            };
        }

        return shaped;
    }
}

sealed record GraphqlRequest(string Query);

sealed record GraphqlResponse(
    Dictionary<string, object?>? Data,
    string[]? Errors)
{
    public bool HasErrors => Errors is { Length: > 0 };

    public static GraphqlResponse FromData(Dictionary<string, object?> data) =>
        new(data, null);

    public static GraphqlResponse FromError(string message) =>
        new(null, [message]);
}
