/*
===================
Stored Procedure to initialize the 'bronze' schema from external csv files.

Steps involved:
  1. Truncates the tables in schema before loading data.
  2. Uses COPY to load CSV files into the tables.
  2. Calculates and returns time taken to load each table.

Usage:
For schema name 'bronze' run: 
  CALL bronze.initialize_bronze();
  
===================
*/

CREATE OR REPLACE PROCEDURE bronze.initialize_bronze()
LANGUAGE plpgsql
AS $$
DECLARE 
	start_time TIMESTAMP;
	end_time TIMESTAMP;
	duration INTERVAL;
BEGIN
	BEGIN
		start_time = CLOCK_TIMESTAMP();
		TRUNCATE bronze.crm_cust_info;
		COPY bronze.crm_cust_info FROM 'C:/Users/Artemis/sql-data-warehouse-project-main/01_datasets/source_crm/cust_info.csv'
		WITH (
			FORMAT CSV,
			HEADER TRUE,
			DELIMITER ','
		);
		end_time = CLOCK_TIMESTAMP();
		RAISE NOTICE 'TABLE crm_cust_info loaded in % seconds', EXTRACT(EPOCH FROM (end_time - start_time));

		start_time = CLOCK_TIMESTAMP();
		TRUNCATE bronze.crm_prd_info;
		COPY bronze.crm_prd_info FROM 'C:/Users/Artemis/sql-data-warehouse-project-main/01_datasets/source_crm/prd_info.csv'
		WITH(
			FORMAT CSV,
			HEADER TRUE,
			DELIMITER ','
		);
		end_time = CLOCK_TIMESTAMP();
		RAISE NOTICE 'TABLE crm_prd_info loaded in % seconds', EXTRACT(EPOCH FROM (end_time - start_time));
		
		start_time = CLOCK_TIMESTAMP();
		TRUNCATE bronze.crm_sales_details;
		COPY bronze.crm_sales_details FROM 'C:/Users/Artemis/sql-data-warehouse-project-main/01_datasets/source_crm/sales_details.csv'
		WITH(
			FORMAT CSV,
			HEADER TRUE,
			DELIMITER ','
		);
		end_time = CLOCK_TIMESTAMP();
		RAISE NOTICE 'TABLE crm_sales_details loaded in % seconds', EXTRACT(EPOCH FROM (end_time - start_time));
		
		start_time = CLOCK_TIMESTAMP();
		TRUNCATE bronze.erp_cust_az12;
		
		COPY bronze.erp_cust_az12 FROM 'C:/Users/Artemis/sql-data-warehouse-project-main/01_datasets/source_erp/CUST_AZ12.csv'
		WITH(
			FORMAT CSV,
			HEADER TRUE,
			DELIMITER ','
		);
		end_time = CLOCK_TIMESTAMP();
		RAISE NOTICE 'TABLE erp_cust_az12 loaded in % seconds', EXTRACT(EPOCH FROM (end_time - start_time));
		
		start_time = CLOCK_TIMESTAMP();
		TRUNCATE bronze.erp_loc_a101;
		
		COPY bronze.erp_loc_a101 FROM 'C:/Users/Artemis/sql-data-warehouse-project-main/01_datasets/source_erp/LOC_A101.csv'
		WITH(
			FORMAT CSV,
			HEADER TRUE,
			DELIMITER ','
		);
		end_time = CLOCK_TIMESTAMP();
		RAISE NOTICE 'TABLE erp_loc_a101 loaded in % seconds', EXTRACT(EPOCH FROM (end_time - start_time));
		
		start_time = CLOCK_TIMESTAMP();
		TRUNCATE bronze.erp_px_cat_g1v2;
		COPY bronze.erp_px_cat_g1v2 FROM 'C:/Users/Artemis/sql-data-warehouse-project-main/01_datasets/source_erp/PX_CAT_G1V2.csv'
		WITH(
			FORMAT CSV,
			HEADER TRUE,
			DELIMITER ','
		);
		end_time = CLOCK_TIMESTAMP();
		RAISE NOTICE 'TABLE erp_px_cat_g1v2 loaded in % seconds', EXTRACT(EPOCH FROM (end_time - start_time));
		
	EXCEPTION
		WHEN OTHERS THEN
			RAISE NOTICE 'ERROR DETECTED: %', SQLERRM;
	END;
END;	
$$;

