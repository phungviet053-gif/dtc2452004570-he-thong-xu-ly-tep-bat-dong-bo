using System.Text.Json.Serialization;
using FileProcessor.Api;
using FileProcessor.Shared;
using Microsoft.Data.Sqlite;
using Microsoft.EntityFrameworkCore;

var builder = WebApplication.CreateBuilder(args);

var connectionString = builder.Configuration.GetConnectionString("DefaultConnection")
    ?? "Data Source=storage/fileprocessor.db";
var uploadPath = builder.Configuration["Storage:UploadPath"] ?? "storage/uploads";
var outputPath = builder.Configuration["Storage:OutputPath"] ?? "storage/outputs";

Directory.CreateDirectory(uploadPath);
Directory.CreateDirectory(outputPath);

var sqliteConnection = new SqliteConnectionStringBuilder(connectionString);
if (!string.IsNullOrWhiteSpace(sqliteConnection.DataSource)
    && sqliteConnection.DataSource != ":memory:"
    && !sqliteConnection.DataSource.StartsWith("file:", StringComparison.OrdinalIgnoreCase))
{
    var databaseDirectory = Path.GetDirectoryName(Path.GetFullPath(sqliteConnection.DataSource));
    if (!string.IsNullOrEmpty(databaseDirectory))
    {
        Directory.CreateDirectory(databaseDirectory);
    }
}

builder.Services.AddDbContext<AppDbContext>(options => options.UseSqlite(connectionString));
builder.Services.ConfigureHttpJsonOptions(options =>
    options.SerializerOptions.Converters.Add(new JsonStringEnumConverter()));
builder.Services.AddProblemDetails();
builder.Services.AddOpenApi();
builder.Services.AddSingleton<IJobPublisher>(_ =>
{
    var configuration = builder.Configuration;
    return new RabbitMqJobPublisher(
        configuration["RabbitMQ:HostName"] ?? "localhost",
        configuration.GetValue<int?>("RabbitMQ:Port") ?? 5672,
        configuration["RabbitMQ:UserName"] ?? "guest",
        configuration["RabbitMQ:Password"] ?? "guest",
        configuration["RabbitMQ:QueueName"] ?? "file-jobs");
});
builder.Services.AddScoped<IFileProcessorService>(serviceProvider =>
    new FileProcessorService(
        serviceProvider.GetRequiredService<AppDbContext>(),
        uploadPath,
        outputPath,
        serviceProvider.GetRequiredService<IJobPublisher>(),
        serviceProvider.GetRequiredService<ILogger<FileProcessorService>>()));

var app = builder.Build();

if (app.Environment.IsDevelopment())
{
    app.MapOpenApi();
}

app.UseExceptionHandler();
app.UseHttpsRedirection();

await using (var scope = app.Services.CreateAsyncScope())
{
    var db = scope.ServiceProvider.GetRequiredService<AppDbContext>();
    db.Database.EnsureCreated();
}

app.MapFileEndpoints();
app.MapJobEndpoints();

app.Run();
