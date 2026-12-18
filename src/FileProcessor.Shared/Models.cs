namespace FileProcessor.Shared;

public enum JobStatus
{
    Pending,
    Processing,
    Completed,
    Failed
}

public class FileRecord
{
    public Guid Id { get; set; } = Guid.NewGuid();
    public string OriginalName { get; set; } = string.Empty;
    public string StoragePath { get; set; } = string.Empty;
    public string? ContentType { get; set; }
    public long Size { get; set; }
    public DateTime CreatedAt { get; set; } = DateTime.UtcNow;
}

public class JobRecord
{
    public Guid Id { get; set; } = Guid.NewGuid();
    public Guid FileId { get; set; }
    public string Operation { get; set; } = "zip";
    public JobStatus Status { get; set; } = JobStatus.Pending;
    public string? ResultPath { get; set; }
    public string? ErrorMessage { get; set; }
    public DateTime CreatedAt { get; set; } = DateTime.UtcNow;
    public DateTime UpdatedAt { get; set; } = DateTime.UtcNow;
}

public record CreateJobRequest(Guid FileId, string Operation = "zip");
public record JobMessage(Guid JobId, Guid FileId, string Operation);
