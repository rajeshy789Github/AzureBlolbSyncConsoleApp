using BmaBlobSync.Helper;
using NLog;
using System;
using System.Collections.Generic;
using System.Configuration;
using System.Linq;
using System.Text;
using System.Threading.Tasks;

namespace BmaBlobSync
{
    internal class Program
    {
        private static readonly Logger _logger = LogManager.GetCurrentClassLogger();
        static async Task Main(string[] args)
        {
            try
            {
                var blobService = new AzureBlobService();
                var reportableEvents = await blobService.GetAllReportableEventsAsync();
                var successfulEventIds = new List<int>();
                var failedEventIds = new List<int>();

                //var allowedIds = new HashSet<int> {7747 };
                //var testreportableEvents = reportableEvents.Where(e => allowedIds.Contains(e.ReportableEventId));              

                foreach (var rptEvnt in reportableEvents)
                {
                        try
                        {
                            var result = await blobService.UploadReportableEventAttachmentsToBlobAsync(rptEvnt.ReportableEventId);
                            if (result.FailedFiles.Count == 0)
                               successfulEventIds.Add(rptEvnt.ReportableEventId);
                            else
                               failedEventIds.Add(rptEvnt.ReportableEventId);
                        }
                        catch (Exception ex)
                        {
                            _logger.Error(ex, $"Error uploading for ReportableEventId: {rptEvnt.ReportableEventId}");
                            failedEventIds.Add(rptEvnt.ReportableEventId);
                        }                                        
                }
                _logger.Info($"Upload Summary → Total: {successfulEventIds.Count + failedEventIds.Count}, " +
                            $"Success: {successfulEventIds.Count} : [{string.Join(",", successfulEventIds)}], " +
                            $"Failed: {failedEventIds.Count} : [{string.Join(",", failedEventIds)}]"
                        );

            }
            catch (Exception ex)
            {
                _logger.Fatal(ex, "Unhandled exception in Main method.");
            }           
        }    
    }
}
