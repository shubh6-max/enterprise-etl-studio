/*
  ETL Studio: local SQL Server setup (v1 target).

  Run once as a sysadmin (SSMS, or: sqlcmd -S localhost -E -b -i sqlserver_setup.sql).
  Safe to re-run: each object is created only if it is missing, and the login's password is
  never changed after the first run. With sqlcmd, -b stops at the first error.

  BEFORE RUNNING: replace <CHANGE_ME_strong_password> in step 1 with a strong password of your
  own. Keep it out of source control. The app reads its connection string from the environment
  variable named in the connection's dsn_env (e.g. ETL_SQLSERVER_DSN), for example:
    Driver={ODBC Driver 18 for SQL Server};Server=localhost;Database=ETL_STUDIO;
    UID=etl_studio_app;PWD=<the password you chose>;TrustServerCertificate=yes

  What the app login can do (least privilege):
    - read ETL_STUDIO and every source database (db_datareader)
    - create tables in ETL_STUDIO, but only inside schemas etl and scratch: CREATE TABLE on the
      database lets it create objects, and ALTER on a schema is what allows creating (and
      dropping) tables in that particular schema
    - INSERT, DELETE and SELECT in etl and scratch
    - SHOWPLAN, to validate SQL with EXPLAIN-style plans
  The fixture schema holds fictional sample data for tests and demos; the app only reads it.
*/

-------------------------------------------------------------------------------
-- 1. Login (server level). Fails, and so creates nothing, while the placeholder is unchanged.
-------------------------------------------------------------------------------
DECLARE @password NVARCHAR(128) = N'<CHANGE_ME_strong_password>';

IF NOT EXISTS (SELECT 1 FROM sys.server_principals WHERE name = N'etl_studio_app')
BEGIN
    IF @password LIKE N'<CHANGE[_]ME%'
        THROW 50000, N'Edit this script first: replace <CHANGE_ME_strong_password> with a strong password.', 1;

    -- CREATE LOGIN takes a literal password, so build the statement (quotes doubled).
    DECLARE @create NVARCHAR(MAX) =
        N'CREATE LOGIN etl_studio_app WITH PASSWORD = N''' + REPLACE(@password, N'''', N'''''')
        + N''', CHECK_POLICY = ON;';
    EXEC (@create);
END
GO

-------------------------------------------------------------------------------
-- 2. Database
-------------------------------------------------------------------------------
IF DB_ID(N'ETL_STUDIO') IS NULL
    CREATE DATABASE ETL_STUDIO;
GO

USE ETL_STUDIO;
GO

-------------------------------------------------------------------------------
-- 3. Schemas: etl (deployed models), scratch (previews), fixture (sample data)
-------------------------------------------------------------------------------
IF SCHEMA_ID(N'etl') IS NULL EXEC (N'CREATE SCHEMA etl');
IF SCHEMA_ID(N'scratch') IS NULL EXEC (N'CREATE SCHEMA scratch');
IF SCHEMA_ID(N'fixture') IS NULL EXEC (N'CREATE SCHEMA fixture');
GO

-------------------------------------------------------------------------------
-- 4. Fixture tables (fictional data)
-------------------------------------------------------------------------------
IF OBJECT_ID(N'fixture.customers', N'U') IS NULL
    CREATE TABLE fixture.customers (
        id     INT           NOT NULL CONSTRAINT PK_fixture_customers PRIMARY KEY,
        name   NVARCHAR(100) NULL,
        region NVARCHAR(50)  NULL
    );

IF OBJECT_ID(N'fixture.orders', N'U') IS NULL
    CREATE TABLE fixture.orders (
        id          INT           NOT NULL CONSTRAINT PK_fixture_orders PRIMARY KEY,
        customer_id INT           NULL,  -- deliberately no foreign key: two orders are orphans
        amount      DECIMAL(12,2) NULL,
        order_date  DATE          NULL
    );

IF OBJECT_ID(N'fixture.[Order Lines]', N'U') IS NULL
    CREATE TABLE fixture.[Order Lines] (  -- the space in the name is on purpose (quoting tests)
        order_id INT          NULL,
        line_no  INT          NULL,
        sku      NVARCHAR(20) NULL
    );
GO

IF NOT EXISTS (SELECT 1 FROM fixture.customers)
    INSERT INTO fixture.customers (id, name, region) VALUES
        (1, N'Alder Foods',        N'North'),
        (2, N'Birch Hardware',     N'South'),
        (3, N'Cedar Outfitters',   N'East'),
        (4, N'Dune Electronics',   N'West'),
        (5, N'Elm Stationery',     N'North'),
        (6, N'Fir Garden Supply',  N'South'),
        (7, N'Gorse Bicycles',     N'East'),
        (8, N'Hazel Pharmacy',     N'West');

IF NOT EXISTS (SELECT 1 FROM fixture.orders)
    INSERT INTO fixture.orders (id, customer_id, amount, order_date) VALUES
        (1,   1,   120.50, '2025-01-05'),
        (2,   2,    89.99, '2025-01-12'),
        (3,   3,   450.00, '2025-01-19'),
        (4,   4,    35.25, '2025-02-02'),
        (5,   5,   210.10, '2025-02-09'),
        (6,   6,    64.80, '2025-02-16'),
        (7,   7,   999.99, '2025-02-23'),
        (8,   8,    15.00, '2025-03-02'),
        (9,   1,   300.00, '2025-03-09'),
        (10,  2,    42.42, '2025-03-16'),
        (11,  3,   175.75, '2025-03-23'),
        (12,  4,    58.60, '2025-04-01'),
        (13,  5,   505.05, '2025-04-08'),
        (14,  6,    77.77, '2025-04-15'),
        (15,  7,   130.30, '2025-04-22'),
        (16,  8,    99.10, '2025-05-01'),
        (17,  1,   250.00, '2025-05-08'),
        (18,  2,    18.90, '2025-05-15'),
        (19,  901,  60.00, '2025-05-22'),  -- orphan: no such customer
        (20,  902, 120.00, '2025-05-29');  -- orphan: no such customer

IF NOT EXISTS (SELECT 1 FROM fixture.[Order Lines])
    INSERT INTO fixture.[Order Lines] (order_id, line_no, sku) VALUES
        (1, 1, N'AF-001'),
        (1, 2, N'AF-002'),
        (2, 1, N'BH-010'),
        (3, 1, N'CO-100'),
        (3, 2, N'CO-101'),
        (3, 3, N'CO-102');
GO

-------------------------------------------------------------------------------
-- 5. App user and permissions in ETL_STUDIO
-------------------------------------------------------------------------------
IF DATABASE_PRINCIPAL_ID(N'etl_studio_app') IS NULL
    CREATE USER etl_studio_app FOR LOGIN etl_studio_app;

ALTER ROLE db_datareader ADD MEMBER etl_studio_app;
GRANT CREATE TABLE TO etl_studio_app;
GRANT SHOWPLAN TO etl_studio_app;
GRANT ALTER, INSERT, DELETE, SELECT ON SCHEMA::etl TO etl_studio_app;
GRANT ALTER, INSERT, DELETE, SELECT ON SCHEMA::scratch TO etl_studio_app;
GO

-------------------------------------------------------------------------------
-- 6. Source databases (restored by you): read access only.
--    Repeat this block for each restored source database, replacing <SourceDbName>
--    (use the same names as the connection's source_databases), then run it.
-------------------------------------------------------------------------------
-- USE [<SourceDbName>];
-- GO
-- IF DATABASE_PRINCIPAL_ID(N'etl_studio_app') IS NULL
--     CREATE USER etl_studio_app FOR LOGIN etl_studio_app;
-- ALTER ROLE db_datareader ADD MEMBER etl_studio_app;
-- GRANT SHOWPLAN TO etl_studio_app;  -- plans for queries that read this database
-- GO
