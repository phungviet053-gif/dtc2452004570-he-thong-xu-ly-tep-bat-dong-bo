using Microsoft.EntityFrameworkCore;

namespace FileProcessor.Shared;

public class AppDbContext : DbContext
{
    public AppDbContext(DbContextOptions<AppDbContext> options) : base(options) { }

    public DbSet<FileRecord> Files => Set<FileRecord>();
    public DbSet<JobRecord> Jobs => Set<JobRecord>();
}