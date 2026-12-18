using System.IO.Compression;
using System.Text;
using FileProcessor.Shared;

namespace FileProcessor.Worker;

public sealed record FileProcessingResult(string ResultPath);

public sealed class FileProcessingService(IConfiguration configuration)
{
    private readonly string outputPath = Path.GetFullPath(
        configuration["Storage:OutputPath"] ?? "storage/outputs");

    public async Task<FileProcessingResult> ProcessAsync(
        JobRecord job,
        FileRecord file,
        CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();

        if (!File.Exists(file.StoragePath))
        {
            throw new FileNotFoundException(
                $"Source file was not found at '{file.StoragePath}'.",
                file.StoragePath);
        }

        Directory.CreateDirectory(outputPath);

        var originalName = Path.GetFileName(
            file.OriginalName.Replace('\\', Path.DirectorySeparatorChar)
                .Replace('/', Path.DirectorySeparatorChar));
        var baseName = Path.GetFileNameWithoutExtension(originalName);
        var extension = Path.GetExtension(originalName);
        if (string.IsNullOrWhiteSpace(baseName))
        {
            baseName = "file";
        }

        var resultPath = job.Operation.ToLowerInvariant() switch
        {
            "zip" or "compress" => CreateZip(job.Id, baseName, file.StoragePath, originalName),
            "copy" or "clone" => await CopyAsync(
                job.Id, baseName, extension, file.StoragePath, cancellationToken),
            "info" or "metadata" => await WriteMetadataAsync(
                job, file, baseName, cancellationToken),
            _ => throw new NotSupportedException($"Unsupported operation '{job.Operation}'.")
        };

        return new FileProcessingResult(resultPath);
    }

    private string CreateZip(Guid jobId, string baseName, string sourcePath, string originalName)
    {
        var resultPath = Path.Combine(outputPath, $"{jobId}_{baseName}.zip");
        using (var archive = ZipFile.Open(resultPath, ZipArchiveMode.Create))
        {
            archive.CreateEntryFromFile(sourcePath, originalName);
        }

        return resultPath;
    }

    private async Task<string> CopyAsync(
        Guid jobId,
        string baseName,
        string extension,
        string sourcePath,
        CancellationToken cancellationToken)
    {
        var resultPath = Path.Combine(outputPath, $"{jobId}_{baseName}_copy{extension}");
        await using var source = new FileStream(
            sourcePath,
            FileMode.Open,
            FileAccess.Read,
            FileShare.Read,
            bufferSize: 81920,
            useAsync: true);
        await using var destination = new FileStream(
            resultPath,
            FileMode.Create,
            FileAccess.Write,
            FileShare.None,
            bufferSize: 81920,
            useAsync: true);
        await source.CopyToAsync(destination, cancellationToken);
        return resultPath;
    }

    private async Task<string> WriteMetadataAsync(
        JobRecord job,
        FileRecord file,
        string baseName,
        CancellationToken cancellationToken)
    {
        var resultPath = Path.Combine(outputPath, $"{job.Id}_{baseName}_report.txt");
        var report = string.Join(
            Environment.NewLine,
            $"JobId: {job.Id}",
            $"FileId: {file.Id}",
            $"OriginalName: {file.OriginalName}",
            $"ContentType: {file.ContentType ?? string.Empty}",
            $"SourceSizeBytes: {file.Size}",
            $"Operation: {job.Operation}",
            $"ProcessedAtUtc: {DateTime.UtcNow:O}");
        await File.WriteAllTextAsync(resultPath, report, Encoding.UTF8, cancellationToken);
        return resultPath;
    }
}
