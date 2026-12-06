using FileProcessor.Shared;
using Microsoft.EntityFrameworkCore;

namespace FileProcessor.Api;

internal interface IFileProcessorService
{
    Task<FileResponse> SaveUploadAsync(IFormFile file, CancellationToken cancellationToken);
    Task<JobResponse?> CreateJobAsync(CreateJobRequest request, CancellationToken cancellationToken);
    Task<JobResponse?> GetJobAsync(Guid id, CancellationToken cancellationToken);
    Task<IReadOnlyList<JobResponse>> GetJobsAsync(JobStatus? status, CancellationToken cancellationToken);
    Task<LatestResult?> GetLatestResultAsync(Guid fileId, CancellationToken cancellationToken);
}

internal sealed class FileProcessorService(
    AppDbContext db,
    string uploadPath,
    string outputPath,
    IJobPublisher jobPublisher,
    ILogger<FileProcessorService> logger) : IFileProcessorService
{
    public async Task<FileResponse> SaveUploadAsync(IFormFile file, CancellationToken cancellationToken)
    {
        var extension = Path.GetExtension(Path.GetFileName(file.FileName));
        var storedName = $"{Guid.NewGuid():N}{extension}";
        var storagePath = Path.Combine(uploadPath, storedName);

        await using (var destination = new FileStream(
            storagePath,
            FileMode.CreateNew,
            FileAccess.Write,
            FileShare.None,
            bufferSize: 81920,
            useAsync: true))
        {
            await file.CopyToAsync(destination, cancellationToken);
        }

        var fileRecord = new FileRecord
        {
            OriginalName = Path.GetFileName(file.FileName),
            StoragePath = storagePath,
            ContentType = file.ContentType,
            Size = file.Length
        };

        db.Files.Add(fileRecord);
        await db.SaveChangesAsync(cancellationToken);

        logger.LogInformation(
            "Uploaded file {FileId} ({OriginalName}, {Size} bytes) to {StoragePath}",
            fileRecord.Id,
            fileRecord.OriginalName,
            fileRecord.Size,
            fileRecord.StoragePath);

        return ToResponse(fileRecord);
    }

    public async Task<JobResponse?> CreateJobAsync(
        CreateJobRequest request,
        CancellationToken cancellationToken)
    {
        var fileExists = await db.Files.AnyAsync(file => file.Id == request.FileId, cancellationToken);
        if (!fileExists)
        {
            logger.LogWarning("Cannot create job: file {FileId} does not exist", request.FileId);
            return null;
        }

        var job = new JobRecord
        {
            FileId = request.FileId,
            Operation = request.Operation,
            Status = JobStatus.Pending
        };

        db.Jobs.Add(job);
        await db.SaveChangesAsync(cancellationToken);

        await jobPublisher.PublishAsync(
            new JobMessage(job.Id, job.FileId, job.Operation),
            cancellationToken);

        logger.LogInformation(
            "Created and queued job {JobId} for file {FileId} with operation {Operation}",
            job.Id,
            job.FileId,
            job.Operation);

        return ToResponse(job);
    }

    public async Task<JobResponse?> GetJobAsync(Guid id, CancellationToken cancellationToken)
    {
        var job = await db.Jobs.AsNoTracking()
            .FirstOrDefaultAsync(candidate => candidate.Id == id, cancellationToken);
        return job is null ? null : ToResponse(job);
    }

    public async Task<IReadOnlyList<JobResponse>> GetJobsAsync(
        JobStatus? status,
        CancellationToken cancellationToken)
    {
        var query = db.Jobs.AsNoTracking();
        if (status.HasValue)
        {
            query = query.Where(job => job.Status == status.Value);
        }

        var jobs = await query
            .OrderByDescending(job => job.CreatedAt)
            .ToListAsync(cancellationToken);
        return jobs.Select(ToResponse).ToArray();
    }

    public async Task<LatestResult?> GetLatestResultAsync(
        Guid fileId,
        CancellationToken cancellationToken)
    {
        var latestJob = await db.Jobs.AsNoTracking()
            .Where(job => job.FileId == fileId)
            .OrderByDescending(job => job.CreatedAt)
            .FirstOrDefaultAsync(cancellationToken);

        if (latestJob is null)
        {
            return null;
        }

        var resultPath = latestJob.ResultPath;
        if (latestJob.Status == JobStatus.Completed && !string.IsNullOrWhiteSpace(resultPath))
        {
            var outputRoot = Path.GetFullPath(outputPath);
            var resolvedPath = Path.GetFullPath(resultPath);
            if (!IsWithinDirectory(outputRoot, resolvedPath))
            {
                resolvedPath = Path.GetFullPath(Path.Combine(outputRoot, resultPath));
            }

            resultPath = IsWithinDirectory(outputRoot, resolvedPath) ? resolvedPath : null;
        }

        return new LatestResult(latestJob.Status, resultPath, latestJob.ErrorMessage);
    }

    private static FileResponse ToResponse(FileRecord file) =>
        new(file.Id, file.OriginalName, file.ContentType, file.Size, AsUtcOffset(file.CreatedAt));

    private static JobResponse ToResponse(JobRecord job) =>
        new(
            job.Id,
            job.FileId,
            job.Operation,
            job.Status,
            job.ErrorMessage,
            AsUtcOffset(job.CreatedAt),
            AsUtcOffset(job.UpdatedAt));

    private static DateTimeOffset AsUtcOffset(DateTime value) =>
        new(DateTime.SpecifyKind(value, DateTimeKind.Utc));

    private static bool IsWithinDirectory(string directory, string path)
    {
        var relativePath = Path.GetRelativePath(directory, path);
        return relativePath != "."
            && relativePath != ".."
            && !relativePath.StartsWith($"..{Path.DirectorySeparatorChar}", StringComparison.Ordinal)
            && !Path.IsPathRooted(relativePath);
    }
}
