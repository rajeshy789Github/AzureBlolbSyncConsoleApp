using BmaBlobSync.Helper;
using BmaBlobSync.Model;
using System;
using System.Collections.Generic;
using System.Data.SqlClient;
using System.IO;
using System.Threading.Tasks;
using Azure.Storage.Blobs;
using System.Configuration;
using System.Data;
using System.Linq;
using System.Runtime.Remoting.Messaging;

namespace BmaBlobSync
{
    internal class AzureBlobService
    {        
        private readonly string _sqlConnection;

        public AzureBlobService()
        {           
         _sqlConnection = ConfigurationManager.ConnectionStrings["BMAConnection"].ConnectionString;
        }
        public async Task<UploadSummary> UploadReportableEventAttachmentsToBlobAsync(int reportableEventId)
        {
            var summary = new UploadSummary { ReportableEventId = reportableEventId };

            if (reportableEventId <= 0)
            {
                LogHelper.Logger.Warn("Upload aborted: reportableEventId must be greater than 0.");
                return summary;
            }

            var eventAttachments = await GetReportableEventAttachmentsAsync(reportableEventId);
            summary.TotalFiles = eventAttachments.Count;

            foreach (var doc in eventAttachments)
            {
                bool isUploaded = await ProcessAttachmentAsync(doc);
                if (isUploaded)
                { 
                    summary.SuccessfulFiles.Add((doc.AttachmentId, doc.AttachmentName));
                }
                else
                {
                    summary.FailedFiles.Add((doc.AttachmentId, doc.AttachmentName));
                }
            }

            UploadBlobLogSummary(summary);
            return summary;
        }

        private void UploadBlobLogSummary(UploadSummary summary)
        {            
            var logMessage = $"ReportableEventId={summary.ReportableEventId} Upload Summary: " +
                 $" {summary.SuccessfulFiles.Count}/{summary.TotalFiles} files, ";
            if (summary.SuccessfulFiles.Any())
            {
                //string successFiles = string.Join(", ", summary.SuccessfulFiles);
                //logMessage += $"Success={successFiles}";
                logMessage += $"Success={summary.SuccessfulFiles.Count}";
            }
                

            if (summary.FailedFiles.Any())
            {
                string failedFiles = string.Join(", ", summary.FailedFiles);
                logMessage += $", Failed={failedFiles}";
            }

            LogHelper.Logger.Info(logMessage);
            
        }        
        public async Task<List<ReportableEventModel>> GetAllReportableEventsAsync()
        {
            var rptEvents = new List<ReportableEventModel>();
            try
            {
                using (SqlConnection con = new SqlConnection(_sqlConnection))
                {
                    await con.OpenAsync();

                    using (SqlCommand cmd = new SqlCommand("up_GetAllReportableEvents_Blob", con))
                    {
                        cmd.CommandType = CommandType.StoredProcedure;
                        cmd.CommandTimeout = 0;

                        using (SqlDataReader reader = await cmd.ExecuteReaderAsync())
                        {
                            DataTable dt = new DataTable();
                            dt.Load(reader);

                            rptEvents = dt.AsEnumerable()
                                .Select(row => new ReportableEventModel
                                {
                                    ReportableEventId = row.Field<int?>("ReportableEventId") ?? 0,
                                    ReportableMasterId = row["ReportableMasterId"]?.ToString() ?? string.Empty,
                                    EventType = row.Field<string>("EventType") ?? string.Empty,
                                    EventSeverity = row.Field<string>("EventSeverity") ?? string.Empty,
                                    EventStatus = row.Field<string>("EventStatus") ?? string.Empty
                                }).ToList();
                        }
                        if (con != null && con.State == ConnectionState.Open) con.Close();
                    }
                }
            }
            catch (Exception ex)
            { 
            }

            return rptEvents;
        }
        public async Task<List<AttachmentMeta>> GetReportableEventAttachments1(int reportableEventId)
        {
            var attachments = new List<AttachmentMeta>();
            try
            {
                using (SqlConnection con = new SqlConnection(_sqlConnection))
                {
                    await con.OpenAsync();
                    using (SqlCommand cmd = new SqlCommand("up_GetReportableEventAttachments_Blob", con))
                    {
                        cmd.CommandType = CommandType.StoredProcedure;
                        cmd.CommandTimeout = 0;
                        cmd.Parameters.AddWithValue("@ReportableEventId", reportableEventId);
                        await con.OpenAsync(); 
                        using (SqlDataReader reader = await cmd.ExecuteReaderAsync())
                        {
                            DataTable dt = new DataTable();
                            dt.Load(reader);

                             attachments = dt.AsEnumerable()
                                            .Select(row => new AttachmentMeta
                                            {
                                                AttachmentId = row.Field<int?>("AttachmentId") ?? 0,
                                                DocType = row.Field<string>("DocType") ?? string.Empty,
                                                DocEntityType = AttachmentEntityType.ReportableEvent,
                                                ReportableEventId = row.Field<int?>("ReportableEventId") ?? 0, 
                                                AttachmentName = row.Field<string>("AttachmentName") ?? string.Empty,
                                                AttachmentType = row.Field<string>("AttachmentType") ?? string.Empty,
                                                AttachmentData = row["AttachmentData"]?.ToString() ?? string.Empty
                                                //AttachmentData = reader["AttachmentData"] != DBNull.Value
                                                //                 ? Convert.ToBase64String((byte[])reader["AttachmentData"])
                                                //                 : string.Empty,
                                            })
                                            .ToList();
                        }
                        if (con != null && con.State == ConnectionState.Open) con.Close();
                    }

                }
            }
            catch (Exception ex)
            {
                throw;
            }
            return attachments;
        }

        public async Task<List<AttachmentMeta>> GetReportableEventAttachmentsAsync(int reportableEventId)
        {
            var attachments = new List<AttachmentMeta>();

            try
            {
                using (SqlConnection con = new SqlConnection(_sqlConnection))
                {
                    await con.OpenAsync();  
                    using (SqlCommand cmd = new SqlCommand("up_GetReportableEventAttachments_Blob", con))
                    {
                        cmd.CommandType = CommandType.StoredProcedure;
                        cmd.CommandTimeout = 0;
                        cmd.Parameters.AddWithValue("@ReportableEventId", reportableEventId);

                        using (SqlDataReader reader = await cmd.ExecuteReaderAsync())
                        {
                            DataTable dt = new DataTable();
                            dt.Load(reader);

                            attachments = dt.AsEnumerable()
                                .Select(row => new AttachmentMeta
                                {
                                    AttachmentId = row.Field<int?>("AttachmentId") ?? 0,
                                    DocType = row.Field<string>("DocType") ?? string.Empty,
                                    DocEntityType = AttachmentEntityType.ReportableEvent,
                                    ReportableEventId = row.Field<int?>("ReportableEventId") ?? 0,
                                    AttachmentName = row.Field<string>("AttachmentName") ?? string.Empty,
                                    AttachmentType = row.Field<string>("AttachmentType") ?? string.Empty,
                                    AttachmentData = row["AttachmentData"]?.ToString() ?? string.Empty,
                                })
                                .ToList();
                        }
                        //if (con != null && con.State == ConnectionState.Open) con.Close();
                    }
                }
            }
            catch (Exception ex)
            { 
                throw;
            }

            return attachments;
        }

        private async Task<bool> ProcessAttachmentAsync(AttachmentMeta doc)
        {
            AzureHelper azureHelper = new AzureHelper();
            try
            {
                byte[] fileBytes = Convert.FromBase64String(doc.AttachmentData);
                string blobUrl = await azureHelper.UploadFileAsync(
                    doc.DocEntityType,
                    doc.DocType,
                    doc.AttachmentName,
                    fileBytes,
                    doc.ReportableEventId.ToString());

                await MarkAttachmentStatus(doc, true, null);
                return true;
            }
            catch (FormatException)
            {
                await MarkAttachmentStatus(doc, false, "Invalid Base64");
                return false;
            }
            catch (Exception ex)
            {
                await MarkAttachmentStatus(doc, false, ex.Message);
                return false;
            }
        }

        private async Task MarkAttachmentStatus(AttachmentMeta doc, bool uploaded, string failureReason)
        {
            using (SqlConnection con = new SqlConnection(_sqlConnection))
            {
                await con.OpenAsync();
                using (SqlCommand cmd = new SqlCommand(@"
                        MERGE BlobUploadAttachmentStatus AS target
                        USING (SELECT @AttachmentId AS AttachmentId, @DocType AS DocType) AS source
                        ON target.AttachmentId = source.AttachmentId AND target.DocType = source.DocType
                        WHEN MATCHED THEN
                            UPDATE SET Uploaded = @Uploaded,
                                       UploadedDate = CASE WHEN @Uploaded = 1 THEN GETDATE() ELSE UploadedDate END,
                                       Failed = CASE WHEN @Uploaded = 1 THEN 0 ELSE 1 END,
                                       FailureReason = @FailureReason
                        WHEN NOT MATCHED THEN
                            INSERT (AttachmentId, ReportableEventId, DocType, AttachmentName, AttachmentType, Uploaded, UploadedDate, Failed, FailureReason)
                            VALUES (@AttachmentId, @ReportableEventId, @DocType, @AttachmentName, @AttachmentType, @Uploaded, CASE WHEN @Uploaded = 1 THEN GETDATE() ELSE NULL END, CASE WHEN @Uploaded = 1 THEN 0 ELSE 1 END, @FailureReason);",
                                con))
                {
                    cmd.Parameters.AddWithValue("@AttachmentId", doc.AttachmentId);
                    cmd.Parameters.AddWithValue("@ReportableEventId", doc.ReportableEventId);
                    cmd.Parameters.AddWithValue("@DocType", doc.DocType);
                    cmd.Parameters.AddWithValue("@AttachmentName", doc.AttachmentName ?? string.Empty);
                    cmd.Parameters.AddWithValue("@AttachmentType", doc.AttachmentType ?? string.Empty);
                    cmd.Parameters.AddWithValue("@Uploaded", uploaded ? 1 : 0);
                    cmd.Parameters.AddWithValue("@FailureReason", (object)failureReason ?? DBNull.Value);

                    await cmd.ExecuteNonQueryAsync();
                }
            }
        }

        public async Task<List<AttachmentMeta>> GetPendingAttachmentsAsync(int reportableEventId)
        {
            var attachments = new List<AttachmentMeta>();

            using (var conn = new SqlConnection(_sqlConnection))
            using (var cmd = new SqlCommand("up_GetPendingAttachmentsByEvent_Blob", conn))
            {
                cmd.CommandType = CommandType.StoredProcedure;
                cmd.Parameters.AddWithValue("@ReportableEventId", reportableEventId);

                await conn.OpenAsync();
                using (var reader = await cmd.ExecuteReaderAsync())
                {
                    while (await reader.ReadAsync())
                    {
                        attachments.Add(new AttachmentMeta
                        {
                            AttachmentId = reader.GetInt32(reader.GetOrdinal("AttachmentId")),
                            DocType = reader.GetString(reader.GetOrdinal("DocType")),
                            AttachmentName = reader.GetString(reader.GetOrdinal("AttachmentName")),
                            AttachmentType = reader.GetString(reader.GetOrdinal("AttachmentType")),
                            AttachmentData = reader["AttachmentData"] != DBNull.Value
                                              ? Convert.ToBase64String((byte[])reader["AttachmentData"])
                                              : string.Empty,
                            ReportableEventId = reader.GetInt32(reader.GetOrdinal("ReportableEventId")) 
                        });
                    }
                }
            }

            return attachments;
        }
        public async Task MarkAttachmentStatusAsync( int attachmentId, string docType, int reportableEventId, bool uploaded, string failureReason = null)
         {
               using (var conn = new SqlConnection(_sqlConnection))
               using (var cmd = new SqlCommand(@"
                    MERGE BlobUploadAttachmentStatus AS target
                    USING (SELECT @AttachmentId AS AttachmentId, @DocType AS DocType) AS source
                    ON (target.AttachmentId = source.AttachmentId AND target.DocType = source.DocType)
                    WHEN MATCHED THEN 
                        UPDATE SET Uploaded = @Uploaded,
                                   UploadedDate = CASE WHEN @Uploaded = 1 THEN GETDATE() ELSE NULL END,
                                   Failed = CASE WHEN @Uploaded = 0 THEN 1 ELSE 0 END,
                                   FailureReason = @FailureReason
                    WHEN NOT MATCHED THEN
                        INSERT (AttachmentId, ReportableEventId, DocType, AttachmentName, AttachmentType, Uploaded, UploadedDate, Failed, FailureReason)
                        VALUES (@AttachmentId, @ReportableEventId, @DocType, '', '', @Uploaded, CASE WHEN @Uploaded = 1 THEN GETDATE() ELSE NULL END, CASE WHEN @Uploaded = 0 THEN 1 ELSE 0 END, @FailureReason);
                    ", conn))
                                {
                                    cmd.Parameters.AddWithValue("@AttachmentId", attachmentId);
                                    cmd.Parameters.AddWithValue("@DocType", docType);
                                    cmd.Parameters.AddWithValue("@ReportableEventId", reportableEventId);
                                    cmd.Parameters.AddWithValue("@Uploaded", uploaded);
                                    cmd.Parameters.AddWithValue("@FailureReason", (object)failureReason ?? DBNull.Value);

                                    await conn.OpenAsync();
                                    await cmd.ExecuteNonQueryAsync();
                                }
        }

    }
}
