# Azunt.ApplicantTypeManagement

`ApplicantTypesTableBuilder` initializes the SQL Server `ApplicantTypes` table in a master database or in databases listed in the master tenant directory.

## Supported frameworks

| Target | Microsoft.Data.SqlClient |
| --- | --- |
| .NET 8 | 6.1.8 |
| .NET 10 | 6.1.8 |
| .NET 11 | 7.1.2 |

The package uses SqlClient directly and the Microsoft.Extensions abstractions for configuration, dependency injection and logging. Applications using EF Core, Dapper or Azunt APIs should reference those packages directly. When using a SqlClient 7 connection string with Microsoft Entra authentication, install the matching `Microsoft.Data.SqlClient.Extensions.Azure` package in the host.

## Usage

Register logging and configuration with your host and set `ConnectionStrings:DefaultConnection` to the master database. Choose the operation appropriate for the deployment.

```csharp
using Azunt.ApplicantTypeManagement;

// Initialize the master database only.
await ApplicantTypesTableBuilder.RunAsync(services, forMaster: true);
```

For tenant databases, use `forMaster: false`. This reads the `ConnectionString` column of `dbo.Tenants` and processes each nonempty connection string. The builder can create the table, add missing columns and enforce a nonblank, unique name. It inserts Vendor and Employee only when the table is empty. Check existing data and schema permissions before running. Review the logs for failures in individual databases.

## Build and pack

Use the .NET 11 SDK from the repository root. Build the library project directly to run these commands independently of the SQL Server database project.

```powershell
$project = "src/Azunt.ApplicantTypeManagement/Azunt.ApplicantTypeManagement/Azunt.ApplicantTypeManagement.csproj"
dotnet build $project -c Release -m:1
dotnet pack $project -c Release -m:1 --no-build -o ./artifacts
```
