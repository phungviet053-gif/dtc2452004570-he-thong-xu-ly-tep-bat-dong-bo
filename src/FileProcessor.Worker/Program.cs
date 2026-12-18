using FileProcessor.Shared;
using FileProcessor.Worker;
using Microsoft.Data.Sqlite;
using Microsoft.EntityFrameworkCore;

var builder = Host.CreateApplicationBuilder(args);

var connectionString = builder.Configuration.GetConnectionString("DefaultConnection")
    ?? "Data Source=storage/fileprocessor.db";
var uploadPath = Path.GetFullPath(builder.Configuration["Storage:UploadPath"] ?? "storage/uploads");
var outputPath = Path.GetFullPath(builder.Configuration["Storage:OutputPath"] ?? "storage/outputs");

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
builder.Services.AddScoped<FileProcessingService>();
builder.Services.AddHostedService<Worker>();

var host = builder.Build();

await using (var scope = host.Services.CreateAsyncScope())
{
    var db = scope.ServiceProvider.GetRequiredService<AppDbContext>();
    db.Database.EnsureCreated();
}

await host.RunAsync();
