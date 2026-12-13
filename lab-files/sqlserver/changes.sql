USE amerimed;
GO
-- Patients: patient 3 moves from North to South
UPDATE dbo.Patients SET Region = 'South' WHERE PatientID = 3;

-- Doctors: a new pediatrician, and doctor 3 changes specialty
INSERT dbo.Doctors (DoctorID, DoctorName, LicenseNumber, Specialty)
VALUES (6, N'Doctor 6', 'LIC-6', 'Pediatrics');
UPDATE dbo.Doctors SET Specialty = 'Family Medicine' WHERE DoctorID = 3;

-- Medications: a new medication, a price change, and an unused medication removed
INSERT dbo.Medications (MedicationID, MedicationName, MedicationCode, UnitCost)
VALUES (6, N'Training medication 6', 'MED-6', 30.00);
UPDATE dbo.Medications SET UnitCost = 12.50 WHERE MedicationID = 2;
DELETE dbo.Medications WHERE MedicationID = 5;

-- Encounters: encounter 4 is estimated, then confirmed (two updates)...
UPDATE dbo.Encounters SET Status = 'Pending', Charge = 160, Note = N'charge estimated'
WHERE EncounterID = 4;
UPDATE dbo.Encounters SET Status = 'closed', Charge = 175, Note = N'charge confirmed',
       RecordedAt = SYSDATETIMEOFFSET()
WHERE EncounterID = 4;
-- ...and patient 5 has a first visit with the new doctor
INSERT dbo.Encounters (EncounterID, PatientID, EncounterReference, EncounterType, Status, Charge,
  ServiceUnits, EncounterDate, StartedAt, RecordedAt, Note, BackupNote, ParentEncounterID, DoctorID)
VALUES (13, 5, N'  Mu-Thirteen', 'b', 'Open', 90, 1, '20250115',
        '2025-01-15T09:02:00', '2025-01-15T09:02:00+00:00', N'first visit', NULL, NULL, 6);

-- Prescriptions: RX-5 is cancelled, and encounter 13 gets the new medication
DELETE dbo.Prescriptions WHERE PrescriptionID = 5;
INSERT dbo.Prescriptions (PrescriptionID, EncounterID, MedicationID, PrescriptionReference, Quantity)
VALUES (6, 13, 6, 'rx-6', 1);
GO
