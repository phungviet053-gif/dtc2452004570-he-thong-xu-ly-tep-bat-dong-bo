using System.Net.Mime;
using FileProcessor.Shared;
using Microsoft.AspNetCore.Http.HttpResults;
using Microsoft.AspNetCore.Mvc;

namespace FileProcessor.Api;

internal static class FileEndpoints
{
    public static void MapFileEndpoints(this WebApplication app)
    {
        app.MapPost("/files", async Task<Results<Created<FileResponse>, BadRequest<ProblemDetails>>> (
            HttpRequest request,
            IFileProcessorService service,
            CancellationToken cancellationToken) =>
        {
            if (!request.HasFormContentType)
            {
                return TypedResults.BadRequest(new ProblemDetails
                {
                    Status = StatusCodes.Status400BadRequest,
                    Title = "A multipart/form-data request is required."
                });
            }

            var form = await request.ReadFormAsync(cancellationToken);
            var file = form.Files.GetFile("file");
            if (file is null || file.Length == 0)
            {
                return TypedResults.BadRequest(new ProblemDetails
                {
                    Status = StatusCodes.Status400BadRequest,
                    Title = "Provide a non-empty file in the 'file' form field."
                });
            }

            var response = await service.SaveUploadAsync(file, cancellationToken);
            return TypedResults.Created($"/files/{response.Id}/result", response);
        })
            .WithName("UploadFile")
            .WithSummary("Upload a file")
            .WithDescription("Stores an uploaded multipart/form-data file and returns its metadata.")
            .Accepts<IFormFile>(MediaTypeNames.Multipart.FormData)
            .Produces<FileResponse>(StatusCodes.Status201Created)
            .ProducesProblem(StatusCodes.Status400BadRequest);

        app.MapGet("/files/{id:guid}/result", async Task<IResult> (
            Guid id,
            IFileProcessorService service,
            CancellationToken cancellationToken) =>
        {
            var latest = await service.GetLatestResultAsync(id, cancellationToken);
            if (latest is null)
            {
                return TypedResults.Problem(
                    statusCode: StatusCodes.Status404NotFound,
                    title: "No processing job was found for this file.");
            }

            if (latest.Status == JobStatus.Failed)
            {
                return TypedResults.Problem(
                    statusCode: StatusCodes.Status422UnprocessableEntity,
                    title: "File processing failed.",
                    detail: latest.ErrorMessage ?? "The processing job failed without an error message.");
            }

            if (latest.Status != JobStatus.Completed)
            {
                return TypedResults.Problem(
                    statusCode: StatusCodes.Status409Conflict,
                    title: "The file result is not ready.",
                    detail: $"The latest job is currently {latest.Status}.");
            }

            if (string.IsNullOrWhiteSpace(latest.ResultPath) || !File.Exists(latest.ResultPath))
            {
                return TypedResults.Problem(
                    statusCode: StatusCodes.Status404NotFound,
                    title: "The completed job result file could not be found.");
            }

            var contentType = "application/octet-stream";
            var contentTypeProvider = new Microsoft.AspNetCore.StaticFiles.FileExtensionContentTypeProvider();
            if (contentTypeProvider.TryGetContentType(latest.ResultPath, out var detectedContentType))
            {
                contentType = detectedContentType;
            }

            return TypedResults.PhysicalFile(
                latest.ResultPath,
                contentType,
                Path.GetFileName(latest.ResultPath));
        })
            .WithName("GetFileResult")
            .WithSummary("Download the latest file result")
            .WithDescription("Returns the latest completed output or a clear job state/error response.")
            .Produces(StatusCodes.Status200OK)
            .ProducesProblem(StatusCodes.Status404NotFound)
            .ProducesProblem(StatusCodes.Status409Conflict)
            .ProducesProblem(StatusCodes.Status422UnprocessableEntity);
    }
}
