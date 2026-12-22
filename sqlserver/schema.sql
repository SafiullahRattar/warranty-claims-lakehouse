-- Operational claims database of a new home warranty provider (SQL Server).
-- Run once against a new server: sqlcmd -S <server> -U <user> -i schema.sql
-- Every table carries modified_at, stamped by the application on insert and update. The
-- lakehouse reads each table incrementally by that column, so it is indexed.

IF DB_ID(N'warranty_claims') IS NULL
    CREATE DATABASE warranty_claims;
GO

USE warranty_claims;
GO

IF SCHEMA_ID(N'warranty') IS NULL
    EXEC (N'CREATE SCHEMA warranty');
GO

-- A home enrolled in the warranty program by its builder.
CREATE TABLE warranty.home (
    home_id             INT            NOT NULL CONSTRAINT pk_home PRIMARY KEY,
    enrolment_number    VARCHAR(8)     NOT NULL CONSTRAINT uq_home_enrolment UNIQUE,
    builder_account_id  VARCHAR(18)    NULL,     -- CRM Account Id of the builder
    street_address      NVARCHAR(120)  NOT NULL,
    city                NVARCHAR(60)   NOT NULL,
    province            VARCHAR(2)     NOT NULL,
    postal_code         VARCHAR(7)     NOT NULL,
    home_type           VARCHAR(20)    NOT NULL,
    possession_date     DATE           NOT NULL,
    warranty_start_date DATE           NOT NULL,
    sale_price          DECIMAL(12, 2) NULL,
    modified_at         DATETIME2(0)   NOT NULL
);

-- A warranty claim opened from a CRM case.
CREATE TABLE warranty.claim (
    claim_id           INT            NOT NULL CONSTRAINT pk_claim PRIMARY KEY,
    claim_number       VARCHAR(20)    NOT NULL CONSTRAINT uq_claim_number UNIQUE,
    home_id            INT            NOT NULL
        CONSTRAINT fk_claim_home REFERENCES warranty.home (home_id),
    case_id            VARCHAR(18)    NULL,     -- CRM Case Id the claim was opened from
    coverage_type      VARCHAR(30)    NOT NULL,
    status             VARCHAR(30)    NOT NULL,
    reported_date      DATE           NOT NULL,
    closed_date        DATE           NULL,
    assigned_worker_id VARCHAR(10)    NULL,     -- HR Employee_ID of the claim owner
    claim_cap_amount   DECIMAL(12, 2) NOT NULL,
    modified_at        DATETIME2(0)   NOT NULL
);

-- One reported defect on a claim, with its assessed repair cost.
CREATE TABLE warranty.claim_item (
    claim_item_id   INT            NOT NULL CONSTRAINT pk_claim_item PRIMARY KEY,
    claim_id        INT            NOT NULL
        CONSTRAINT fk_claim_item_claim REFERENCES warranty.claim (claim_id),
    defect_code     VARCHAR(10)    NOT NULL,
    defect_category NVARCHAR(40)   NOT NULL,
    description     NVARCHAR(200)  NULL,
    severity        VARCHAR(10)    NOT NULL,
    assessed_amount DECIMAL(12, 2) NOT NULL,
    is_warranted    BIT            NOT NULL,
    modified_at     DATETIME2(0)   NOT NULL
);

-- A field inspection booked for a claim.
CREATE TABLE warranty.inspection (
    inspection_id       INT          NOT NULL CONSTRAINT pk_inspection PRIMARY KEY,
    claim_id            INT          NOT NULL
        CONSTRAINT fk_inspection_claim REFERENCES warranty.claim (claim_id),
    inspector_worker_id VARCHAR(10)  NULL,     -- HR Employee_ID of the inspector
    scheduled_date      DATE         NOT NULL,
    completed_date      DATE         NULL,
    outcome             VARCHAR(20)  NULL,
    modified_at         DATETIME2(0) NOT NULL
);

-- A payment made on a claim. Rows are posted by the finance system's batch job, which does
-- not check that the claim exists: there is no foreign key here on purpose.
CREATE TABLE warranty.payment (
    payment_id   INT            NOT NULL CONSTRAINT pk_payment PRIMARY KEY,
    claim_id     INT            NOT NULL,
    payment_date DATE           NOT NULL,
    amount       DECIMAL(12, 2) NOT NULL,
    payee_type   VARCHAR(20)    NOT NULL,
    method       VARCHAR(10)    NOT NULL,
    modified_at  DATETIME2(0)   NOT NULL
);

CREATE INDEX ix_home_modified_at ON warranty.home (modified_at);
CREATE INDEX ix_claim_modified_at ON warranty.claim (modified_at);
CREATE INDEX ix_claim_item_modified_at ON warranty.claim_item (modified_at);
CREATE INDEX ix_inspection_modified_at ON warranty.inspection (modified_at);
CREATE INDEX ix_payment_modified_at ON warranty.payment (modified_at);
GO
