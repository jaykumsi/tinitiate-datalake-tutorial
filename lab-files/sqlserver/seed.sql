USE master;
GO
IF DB_ID(N'amerimed') IS NOT NULL BEGIN
  ALTER DATABASE amerimed SET SINGLE_USER WITH ROLLBACK IMMEDIATE;
  DROP DATABASE amerimed;
END;
GO
CREATE DATABASE amerimed;
GO
ALTER DATABASE amerimed SET RECOVERY FULL;
GO
USE amerimed;
GO

CREATE TABLE dbo.Patients (
  PatientID     int          NOT NULL CONSTRAINT PK_Patients PRIMARY KEY,
  PatientName   nvarchar(80) NOT NULL,
  PatientNumber varchar(20)  NOT NULL CONSTRAINT UQ_Patients_PatientNumber UNIQUE,
  Region        varchar(10)  NOT NULL,
  CONSTRAINT CK_Patients_Name CHECK (LEN(LTRIM(RTRIM(PatientName))) > 0)
);
CREATE TABLE dbo.Doctors (
  DoctorID      int          NOT NULL CONSTRAINT PK_Doctors PRIMARY KEY,
  DoctorName    nvarchar(80) NOT NULL,
  LicenseNumber varchar(20)  NOT NULL CONSTRAINT UQ_Doctors_LicenseNumber UNIQUE,
  Specialty     varchar(30)  NOT NULL,
  CONSTRAINT CK_Doctors_Name CHECK (LEN(LTRIM(RTRIM(DoctorName))) > 0)
);
CREATE TABLE dbo.Medications (
  MedicationID   int           NOT NULL CONSTRAINT PK_Medications PRIMARY KEY,
  MedicationName nvarchar(80)  NOT NULL,
  MedicationCode varchar(20)   NOT NULL CONSTRAINT UQ_Medications_MedicationCode UNIQUE,
  UnitCost       decimal(12,2) NOT NULL CONSTRAINT CK_Medications_UnitCost CHECK (UnitCost >= 0),
  CONSTRAINT CK_Medications_Name CHECK (LEN(LTRIM(RTRIM(MedicationName))) > 0)
);
CREATE TABLE dbo.Encounters (
  EncounterID        int               NOT NULL CONSTRAINT PK_Encounters PRIMARY KEY,
  PatientID          int               NOT NULL CONSTRAINT FK_Encounters_Patients REFERENCES dbo.Patients (PatientID),
  EncounterReference nvarchar(80)      NOT NULL CONSTRAINT UQ_Encounters_Reference UNIQUE,
  EncounterType      varchar(10)       NOT NULL CONSTRAINT CK_Encounters_Type CHECK (EncounterType IN ('A','B','C')),
  Status             varchar(10)       NOT NULL CONSTRAINT DF_Encounters_Status DEFAULT ('Open')
                                                CONSTRAINT CK_Encounters_Status CHECK (Status IN ('Open','Closed','Pending')),
  Charge             decimal(12,2)     NULL     CONSTRAINT CK_Encounters_Charge CHECK (Charge >= 0),
  ServiceUnits       int               NOT NULL CONSTRAINT CK_Encounters_ServiceUnits CHECK (ServiceUnits > 0),
  EncounterDate      date              NOT NULL,
  StartedAt          datetime2(3)      NOT NULL,
  RecordedAt         datetimeoffset(3) NOT NULL,
  Note               nvarchar(100)     NULL,
  BackupNote         nvarchar(100)     NULL,
  ParentEncounterID  int               NULL     CONSTRAINT FK_Encounters_Parent REFERENCES dbo.Encounters (EncounterID),
  DoctorID           int               NOT NULL CONSTRAINT FK_Encounters_Doctors REFERENCES dbo.Doctors (DoctorID),
  CONSTRAINT CK_Encounters_NotOwnParent CHECK (ParentEncounterID IS NULL OR ParentEncounterID <> EncounterID),
  CONSTRAINT CK_Encounters_Reference CHECK (LEN(LTRIM(RTRIM(EncounterReference))) > 0)
);
CREATE TABLE dbo.Prescriptions (
  PrescriptionID        int         NOT NULL CONSTRAINT PK_Prescriptions PRIMARY KEY,
  EncounterID           int         NOT NULL CONSTRAINT FK_Prescriptions_Encounters REFERENCES dbo.Encounters (EncounterID),
  MedicationID          int         NOT NULL CONSTRAINT FK_Prescriptions_Medications REFERENCES dbo.Medications (MedicationID),
  PrescriptionReference varchar(20) NOT NULL CONSTRAINT UQ_Prescriptions_Reference UNIQUE,
  Quantity              int         NOT NULL CONSTRAINT CK_Prescriptions_Quantity CHECK (Quantity > 0),
  CONSTRAINT CK_Prescriptions_Reference CHECK (LEN(LTRIM(RTRIM(PrescriptionReference))) > 0)
);
GO

-- Parents before children
INSERT dbo.Patients (PatientID, PatientName, PatientNumber, Region) VALUES
 (1, N'Patients Alpha', 'PAT-1', 'North'), (2, N'Patients Beta', 'PAT-2', 'South'),
 (3, N'Patients Gamma', 'PAT-3', 'North'), (4, N'Patients Delta', 'PAT-4', 'West'),
 (5, N'Patients Unused', 'PAT-5', 'East');

INSERT dbo.Doctors (DoctorID, DoctorName, LicenseNumber, Specialty) VALUES
 (1, N'Doctor 1', 'LIC-1', 'General'), (2, N'Doctor 2', 'LIC-2', 'Cardiology'),
 (3, N'Doctor 3', 'LIC-3', 'General'), (4, N'Doctor 4', 'LIC-4', 'Dermatology'),
 (5, N'Doctor 5', 'LIC-5', 'Neurology');

INSERT dbo.Medications (MedicationID, MedicationName, MedicationCode, UnitCost) VALUES
 (1, N'Training medication 1', 'MED-1', 5), (2, N'Training medication 2', 'MED-2', 10),
 (3, N'Training medication 3', 'MED-3', 15), (4, N'Training medication 4', 'MED-4', 20),
 (5, N'Training medication 5', 'MED-5', 25);

INSERT dbo.Encounters (EncounterID, PatientID, EncounterReference, EncounterType, Status, Charge,
  ServiceUnits, EncounterDate, StartedAt, RecordedAt, Note, BackupNote, ParentEncounterID, DoctorID) VALUES
 (1,  1, N'  Alpha-One  ', 'A', 'Open',    100,  1, '20240101', '2024-01-01T12:30:45.123', '2024-01-01T12:30:45.123+00:00', NULL,         N'backup', NULL, 1),
 (2,  1, N'beta-Two',      'B', 'Closed',  200,  2, '20240102', '2024-01-02T12:30:45.123', '2024-01-02T12:30:45.123+00:00', N'confirmed', NULL,      1,    2),
 (3,  2, N'Gamma-Three ',  'C', 'Pending', 200,  3, '20240102', '2024-01-02T12:30:45.123', '2024-01-02T12:30:45.123+00:00', N'confirmed', N'backup', 1,    3),
 (4,  2, N' Delta-Four',   'A', 'Open',    NULL, 4, '20240103', '2024-01-03T12:30:45.123', '2024-01-03T12:30:45.123+00:00', NULL,         NULL,      2,    4),
 (5,  3, N'Echo-Five',     'B', 'Closed',  50,   1, '20240201', '2024-02-01T12:30:45.123', '2024-02-01T12:30:45.123+00:00', N'confirmed', N'backup', 2,    1),
 (6,  3, N'ALPHA-Six',     'C', 'Pending', 300,  2, '20240210', '2024-02-10T12:30:45.123', '2024-02-10T12:30:45.123+00:00', N'confirmed', NULL,      3,    2),
 (7,  4, N'Zero-Seven',    'A', 'Open',    0,    3, '20240229', '2024-02-29T12:30:45.123', '2024-02-29T12:30:45.123+00:00', NULL,         N'backup', 3,    3),
 (8,  4, N'Review-Eight',  'B', 'Closed',  150,  4, '20240301', '2024-03-01T12:30:45.123', '2024-03-01T12:30:45.123+00:00', N'confirmed', NULL,      4,    4),
 (9,  4, N'Zulu-Nine',     'C', 'Pending', 300,  1, '20240310', '2024-03-10T12:30:45.123', '2024-03-10T12:30:45.123+00:00', N'confirmed', N'backup', 4,    1),
 (10, 4, N'Iota-Ten',      'A', 'Open',    80,   2, '20241103', '2024-11-03T12:30:45.123', '2024-11-03T12:30:45.123+00:00', NULL,         NULL,      5,    2),
 (11, 1, N'Kappa-Eleven',  'B', 'Closed',  120,  3, '20241231', '2024-12-31T12:30:45.123', '2024-12-31T12:30:45.123+00:00', N'confirmed', N'backup', 5,    3),
 (12, 2, N'Last-Twelve',   'C', 'Pending', 200,  4, '20250101', '2025-01-01T12:30:45.123', '2025-01-01T12:30:45.123+00:00', N'confirmed', NULL,      6,    4);

INSERT dbo.Prescriptions (PrescriptionID, EncounterID, MedicationID, PrescriptionReference, Quantity) VALUES
 (1, 1, 1, 'RX-1', 2), (2, 1, 2, 'RX-2', 3), (3, 2, 3, 'RX-3', 1),
 (4, 3, 1, 'RX-4', 2), (5, 6, 4, 'RX-5', 4);
GO

CREATE LOGIN dms_user WITH PASSWORD = '<Strong-DMS-password>', CHECK_POLICY = ON;
CREATE USER dms_user FOR LOGIN dms_user;
ALTER ROLE db_owner ADD MEMBER dms_user;
GRANT VIEW DEFINITION TO dms_user;
GO
SELECT 'Patients' AS table_name, COUNT(*) AS row_count FROM dbo.Patients
UNION ALL SELECT 'Doctors', COUNT(*) FROM dbo.Doctors
UNION ALL SELECT 'Medications', COUNT(*) FROM dbo.Medications
UNION ALL SELECT 'Encounters', COUNT(*) FROM dbo.Encounters
UNION ALL SELECT 'Prescriptions', COUNT(*) FROM dbo.Prescriptions;
SELECT SUM(Charge) AS known_encounter_charges FROM dbo.Encounters;
GO
