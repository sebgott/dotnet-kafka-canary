namespace dotnet_kafka_canary.Shared;

public static class CanaryLog
{
    public static string SingleLine(string? value) =>
        string.IsNullOrEmpty(value) ? "unknown" : value.Replace('\r', ' ').Replace('\n', ' ');
}
