USE master;
GO
BACKUP DATABASE amerimed TO DISK = N'/var/opt/mssql/data/amerimed-full.bak' WITH INIT;
GO
DECLARE @server sysname = @@SERVERNAME;
EXEC sys.sp_adddistributor @distributor=@server, @password=N'<Strong-Distributor-password>';
EXEC sys.sp_adddistributiondb @database=N'distribution';
EXEC sys.sp_adddistpublisher @publisher=@server, @distribution_db=N'distribution', @security_mode=1;
GO
GRANT VIEW SERVER STATE TO dms_user;
GO
USE msdb;
GO
CREATE USER dms_user FOR LOGIN dms_user;
GRANT SELECT ON dbo.backupset TO dms_user;
GRANT SELECT ON dbo.backupmediafamily TO dms_user;
GRANT SELECT ON dbo.backupfile TO dms_user;
GO
EXEC sys.sp_get_distributor;
GO
