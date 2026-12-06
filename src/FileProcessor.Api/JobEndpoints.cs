using FileProcessor.Shared;
using Microsoft.AspNetCore.Http.HttpResults;
using Microsoft.AspNetCore.Mvc;

namespace FileProcessor.Api;

internal static class JobEndpoints
{
    public static void MapJobEndpoints(this WebApplication app)
    {
        app.MapPost("/jobs", async Task<Results<Accepted<JobResponse>, NotFound<ProblemDetails>>> (
            CreateJobRequest request,
            IFileProcessorService service,
            CancellationToken cancellationToken) =>
        {
            var job = await service.CreateJobAsync(request, cancellationToken);
            if (job is null)
            {
                return TypedResults.NotFound(new ProblemDetails
                {
                    Status = StatusCodes.Status404NotFound,
                    Title = $"File '{request.FileId}' was not found."
                });
            }

            return TypedResults.Accepted($"/jobs/{job.Id}", job);
        })
            .WithName("CreateJob")
            .WithSummary("Create a file-processing job")
            .WithDescription("Creates a pending job and publishes its message to the configured RabbitMQ queue.")
            .Produces<JobResponse>(StatusCodes.Status202Accepted)
            .ProducesProblem(StatusCodes.Status404NotFound);

        app.MapGet("/jobs/{id:guid}", async Task<Results<Ok<JobResponse>, NotFound>> (
            Guid id,
            IFileProcessorService service,
            CancellationToken cancellationToken) =>
        {
            var job = await service.GetJobAsync(id, cancellationToken);
            return job is null ? TypedResults.NotFound() : TypedResults.Ok(job);
        })
            .WithName("GetJobById")
            .WithSummary("Get a job")
            .WithDescription("Returns the details of a job by its ID.")
            .Produces<JobResponse>(StatusCodes.Status200OK)
            .Produces(StatusCodes.Status404NotFound);

        app.MapGet("/jobs", async Task<IResult> (
            string? status,
            IFileProcessorService service,
            CancellationToken cancellationToken) =>
        {
            JobStatus? filter = null;
            if (status is not null)
            {
                if (!Enum.TryParse<JobStatus>(status, ignoreCase: true, out var parsedStatus)
                    || !Enum.IsDefined(parsedStatus))
                {
                    return TypedResults.BadRequest(new ProblemDetails
                    {
                        Status = StatusCodes.Status400BadRequest,
                        Title = $"Unknown job status '{status}'.",
                        Detail = $"Allowed values: {string.Join(", ", Enum.GetNames<JobStatus>())}."
                    });
                }

                filter = parsedStatus;
            }

            var jobs = await service.GetJobsAsync(filter, cancellationToken);
            return TypedResults.Ok(jobs);
        })
            .WithName("GetJobs")
            .WithSummary("List jobs")
            .WithDescription("Returns jobs, optionally filtered by their status.")
            .Produces<IReadOnlyList<JobResponse>>(StatusCodes.Status200OK)
            .ProducesProblem(StatusCodes.Status400BadRequest);
    }
}
