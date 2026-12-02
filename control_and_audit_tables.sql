-- Control table, watermark update procedure and audit log (Azure SQL Database)

CREATE TABLE dbo.load_control (
    table_name      VARCHAR(200) NOT NULL PRIMARY KEY,
    source_schema   VARCHAR(100) NOT NULL,
    watermark_col   VARCHAR(100) NOT NULL,
    last_watermark  DATETIME2    NOT NULL DEFAULT '1900-01-01',
    is_active       BIT          NOT NULL DEFAULT 1
);

CREATE TABLE dbo.audit_log (
    audit_id       INT IDENTITY(1,1) PRIMARY KEY,
    pipeline_name  VARCHAR(200),
    table_name     VARCHAR(200),
    source_rows    BIGINT,
    target_rows    BIGINT,
    check_name     VARCHAR(100),
    check_status   VARCHAR(20),      -- PASS / FAIL
    details        VARCHAR(1000),
    run_ts         DATETIME2 DEFAULT SYSUTCDATETIME()
);
GO

-- Called by the ADF Stored Procedure activity after a successful copy
CREATE OR ALTER PROCEDURE dbo.usp_update_watermark
    @table_name VARCHAR(200),
    @new_watermark DATETIME2
AS
BEGIN
    SET NOCOUNT ON;
    UPDATE dbo.load_control
    SET last_watermark = @new_watermark
    WHERE table_name = @table_name;
END;
GO

-- Called by ADF Lookup activity to get the list of tables to load
SELECT table_name, source_schema, watermark_col, last_watermark
FROM dbo.load_control
WHERE is_active = 1;
