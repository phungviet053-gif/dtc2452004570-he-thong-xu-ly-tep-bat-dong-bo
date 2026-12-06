using FileProcessor.Shared;

namespace FileProcessor.Api;

/// <summary>File metadata returned by the API.</summary>
public sealed record FileResponse(
    Guid Id,
    string OriginalName,
    string? ContentType,
    long Size,
    DateTimeOffset CreatedAt);

/// <summary>Job details returned by the API.</summary>
public sealed record JobResponse(
    Guid Id,
    Guid FileId,
    string Operation,
    JobStatus Status,
    string? ErrorMessage,
    DateTimeOffset CreatedAt,
    DateTimeOffset UpdatedAt);

internal sealed record LatestResult(
    JobStatus Status,
    string? ResultPath,
    string? ErrorMessage);
