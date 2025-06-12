

Below is a comprehensive README-style documentation for the stored procedure. You can use this as a reference for future maintenance 
and integration.

---

# Stored Procedure Documentation  
**Procedure Name:** `[hub_serviceinc].[salesforce_workordernumber_proc]`

---

## **Overview**  
This stored procedure is designed for the Retail domain as part of our ETL architecture. Its main purpose is to push data from the Salesforce CPQ work order transformation layer into the hub table. The process supports incremental loading, meaning only new records (based on a partition value) are processed. It includes robust type conversion, metadata enrichment, and detailed logging for both successful loads and error conditions.

---

## **Key Functions**  

1. **Incremental Data Load**  
   - **Filtering:** The procedure only processes records from the source table `[trans_serviceinc_salesforce_cpq].[workordernumber]` where the ingest partition value is greater than the supplied `@lastest_partition`. Additionally, it ignores rows marked as deleted (i.e. `[adle_transaction_code] <> 'D'`).
   - **Partition Tracking:** A variable `@trans_lastest_partition` is set by querying the maximum ingest partition from `[trans_serviceinc_salesforce].[workordernumbernumber]`. This value is used later for load history logging.

2. **Data Transformation and Merge**  
   - **MERGE Operation:**  
     A SQL Server `MERGE` statement is used to combine source and target data. Records are matched by a computed hash key:
     - **When a row matches:** The record in the hub table `[hub_serviceinc].[salesforce_workordernumber]` is updated with processed and cast data from the source. This update also captures current pipeline metadata (e.g., run, trigger information) and sets the transaction code to `'U'` (for Update).
     - **When no match is found:** A new row is inserted into the hub table. The inserted row contains data cast to the proper types from the source along with pipeline metadata, a hash key, and a transaction code of `'I'` (for Insert).
     
   - **Example snippet of the merge logic:**
     
     ```sql
     MERGE INTO [hub_serviceinc].[salesforce_workordernumber] AS tgt
     USING (
         SELECT 
             -- Source columns, each converted via CAST (e.g., CAST([AccountId] AS nvarchar(max))) 
             -- plus metadata columns (e.g. @pipeline_name, @pipeline_run_id, etc.)
         FROM [trans_serviceinc_salesforce_cpq].[workordernumber]
         WHERE ISNULL(ingest_partition, '1900-00-00-00') > @lastest_partition
           AND [adle_transaction_code] <> 'D'
     ) AS src
       ON (src.[hash_key] = tgt.[hash_key])
     
     WHEN MATCHED THEN
         UPDATE
         SET
             -- A full list of tgt.[Column] = src.[Column] assignments, updating the record,
             -- including setting audit fields like hub_load_date_time_utc = GETDATE(),
             -- and pipeline metadata.
     
     WHEN NOT MATCHED THEN
         INSERT (
             -- List of target columns, including those for pipeline metadata,
             -- load date/time, hash_key, and adls_extract_ind.
         )
         VALUES (
             -- Corresponding source values, static values (e.g., 0 for adls_extract_ind),
             -- GETDATE(), 'I' as adle_transaction_code, and the provided pipeline parameter values.
         );
     ```

3. **Post-Load History Logging**  
   - Once the MERGE operation is successful, the procedure calls  
     `[adle_platform_orchestration].[elt_table_load_history_proc]`.  
   - **Purpose:** This logs the load history using parameters such as:
     - A label (`'trans2hub'`) indicating the ETL step.
     - The ELT table configuration identifier (`@elt_table_config_id`).
     - The latest ingest partition obtained earlier (`@trans_lastest_partition`).
     - A status flag (`'Success'`).
     
   ```sql
   EXEC [adle_platform_orchestration].[elt_table_load_history_proc]
        'trans2hub',
        @elt_table_config_id,
        @trans_lastest_partition,
        'Success',
        '';
   ```

4. **Error Handling and Logging**  
   - The procedure employs a TRY...CATCH block:
     - **In the TRY block:** All operations (from partition extraction to the MERGE and calling the load history procedure) are attempted.
     - **In the CATCH block:**  
       Error details are captured including:
       - Database name, error number, severity, state, and the stored procedure name (using `ERROR_PROCEDURE()`).
       - The error message and the current UTC timestamp.
       - The schema name is derived from the pipeline name.
     - These details are sent to `[adle_platform_orchestration].[elt_error_log_proc]` for further analysis.
     - Finally, the error is re-thrown using `THROW` to ensure the calling process is aware of the failure.

   ```sql
   BEGIN CATCH
       DECLARE @db_name VARCHAR(200),
               @schema_name VARCHAR(200),
               @error_nbr INT,
               @error_severity INT,
               @error_state INT,
               @stored_proc_name VARCHAR(200),
               @error_message VARCHAR(8000),
               @created_date_time DATETIME2;
    
       SET @db_name = DB_NAME();
       SET @schema_name = SUBSTRING(@pipeline_name, CHARINDEX('2', @pipeline_name) + 1, LEN(@pipeline_name) - CHARINDEX('2', @pipeline_name) - 3);
       SET @error_nbr = ERROR_NUMBER();
       SET @error_severity = ERROR_SEVERITY();
       SET @error_state = ERROR_STATE();
       SET @stored_proc_name = ERROR_PROCEDURE();
       SET @error_message = ERROR_MESSAGE();
       SET @created_date_time = GETDATE();
    
       EXECUTE [adle_platform_orchestration].[elt_error_log_proc]
           @db_name,
           'ERROR',
           @schema_name,
           @error_nbr,
           @error_severity,
           @error_state,
           @stored_proc_name,
           'PROC',
           @error_message,
           @created_date_time,
           @pipeline_name,
           @pipeline_run_id,
           @pipeline_trigger_name,
           @pipeline_trigger_id,
           @pipeline_trigger_type,
           @pipeline_trigger_date_time_utc;
       
       THROW;
   END CATCH;
   ```

---

## **Parameter Details**

- **`@pipeline_name (VARCHAR(100))`**  
  *Description:* The unique name or identifier of the ETL pipeline that is executing this stored procedure.

- **`@pipeline_run_id (VARCHAR(100))`**  
  *Description:* A unique identifier for the current run of the ETL process.

- **`@pipeline_trigger_name (VARCHAR(100))`**  
  *Description:* The name of the event or trigger that initiated this run.

- **`@pipeline_trigger_id (VARCHAR(100))`**  
  *Description:* A unique identifier for the triggering event.

- **`@pipeline_trigger_type (VARCHAR(100))`**  
  *Description:* Type of the trigger (for example, Scheduled, Manual, etc.).

- **`@pipeline_trigger_date_time_utc (DATETIME2)`**  
  *Description:* The UTC timestamp when the pipeline trigger occurred.

- **`@lastest_partition (VARCHAR(20))`**  
  *Description:* The latest partition value recorded in the hub table. This is used to filter for newer records during incremental load.

- **`@elt_table_config_id (VARCHAR(20))`**  
  *Description:* Configuration identifier for the ELT process—used for logging and audit purposes.

---

## **Workflow Summary**

1. **Initialization & Partition Check:**  
   The procedure first evaluates the current maximum ingest partition from the transformation table so that only new or updated data is processed.

2. **Merge Operation:**  
   Data from the transformation source is merged into the hub:
   - **Update:** For rows that already exist (matched by the hash key).
   - **Insert:** For rows that are new (no match found).
   All source values are cast to the correct types and enriched with pipeline metadata.

3. **Logging Success:**  
   After a successful merge, the procedure logs the load history by recording details about the processed partition and pipeline information.

4. **Error Handling:**  
   If any error occurs:
   - Detailed error information is captured.
   - A separate error logging procedure is invoked.
   - The error is then re-thrown, ensuring the failure is noted by any calling processes.

---

## **Dependencies and External Calls**

- **Source Table:** `[trans_serviceinc_salesforce_cpq].[workordernumber]`  
  Contains the incoming work order records with a partition column for incremental load.

- **Target Table:** `[hub_serviceinc].[salesforce_workordernumber]`  
  The hub table receiving the transformed and merged work order data.

- **Load History Logging:**  
  Called via `[adle_platform_orchestration].[elt_table_load_history_proc]` to record successful ETL operations.

- **Error Logging:**  
  Called via `[adle_platform_orchestration].[elt_error_log_proc]` to capture and store detailed error information.

---

## **Example Execution**

```sql
EXEC [hub_serviceinc].[salesforce_workordernumber_proc]
     @pipeline_name = 'RetailETL_Pipeline',
     @pipeline_run_id = 'RUN_20250612_001',
     @pipeline_trigger_name = 'DailyLoad',
     @pipeline_trigger_id = 'TRIG_12345',
     @pipeline_trigger_type = 'Scheduled',
     @pipeline_trigger_date_time_utc = GETUTCDATE(),
     @lastest_partition = '202506120000',
     @elt_table_config_id = 'CFG_001';
```

---

## **Conclusion**

This procedure is a crucial element in our Retail ETL framework. It ensures data integrity through precise type conversion and metadata 
tagging, supports incremental loading for efficiency, and captures both successful and error events for audit and troubleshooting purposes.

---
