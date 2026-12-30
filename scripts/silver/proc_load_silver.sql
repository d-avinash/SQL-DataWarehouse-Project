/*
===================
Stored Procedure to load silver layer from bronze layer
Purpose:
  This stored procedure performs ETL process to populate the silver
  layer schema tables from bronze layer schema.

Actions Performed:
  1. Truncates silver layer tables.
  2. Inserts transformed and clean data from bronze to silver layer tables.

This stored procedure doesn't accept any parameters and doesnt return any values.

Usage:
CALL silver.load_silver();
===================
*/


CREATE OR REPLACE PROCEDURE silver.load_silver()
LANGUAGE plpgsql
AS $$
DECLARE
	start_time TIMESTAMP;
	end_time TIMESTAMP;
	duration INTERVAL;
	batch_start_time TIMESTAMP;
	batch_end_time TIMESTAMP;
BEGIN
	BEGIN
		batch_start_time = CLOCK_TIMESTAMP();
		
		start_time = CLOCK_TIMESTAMP();
		TRUNCATE TABLE silver.crm_cust_info;
		INSERT INTO silver.crm_cust_info(cst_id, cst_key, cst_firstname, cst_lastname, cst_marital_status, cst_gndr, cst_create_date)
		SELECT 
		cst_id, 
		cst_key,
		TRIM(cst_firstname) as cst_firstname,
		TRIM(cst_lastname) as cst_lastname,
		CASE WHEN UPPER(cst_marital_status) = 'S' THEN 'SINGLE'
			 WHEN UPPER(cst_marital_status) = 'M' THEN 'MARRIED'
			 ELSE 'N/A'
		END cst_marital_status, 
		CASE WHEN UPPER(cst_gndr) = 'F' THEN 'Female'
			 WHEN UPPER(cst_gndr) = 'M' THEN 'Male'
			 ELSE 'N/A'
		END cst_gndr ,
		cst_create_date
		FROM(
			SELECT *,
			ROW_NUMBER() over(partition by cst_id order by cst_create_date desc) date_rank
			FROM bronze.crm_cust_info
		) WHERE date_rank = 1;
		end_time = CLOCK_TIMESTAMP();
		RAISE NOTICE 'TABLE crm_cust_info loaded in % seconds', EXTRACT(EPOCH FROM (end_time - start_time));		
		
		
		start_time = CLOCK_TIMESTAMP();
		TRUNCATE TABLE silver.crm_prd_info;
		INSERT INTO silver.crm_prd_info(prd_id, cat_id, prd_key, prd_nm, prd_cost, prd_line, prd_start_dt, prd_end_dt)
		SELECT
		prd_id,
		REPLACE(SUBSTRING(prd_key, 1, 5), '-', '_') AS cat_id,
		SUBSTRING(prd_key, 7, LENGTH(prd_key)) AS prd_key,
		prd_nm,
		COALESCE(prd_cost, 0) as prd_cost,	
		CASE UPPER(TRIM(prd_line)) 
			 WHEN 'R' THEN 'Road'
			 WHEN 'M' THEN 'Mountain'
			 WHEN 'S' THEN 'OtherSales'
			 WHEN 'T' THEN 'Touring'
			 ELSE 'N/A'
		END AS prd_line,
		prd_start_dt :: DATE ,
		(LEAD(prd_start_dt) over(partition by prd_key order by prd_start_dt) - INTERVAL '1 day'):: DATE AS prd_end_dt
		FROM bronze.crm_prd_info;
		end_time = CLOCK_TIMESTAMP();
		RAISE NOTICE 'TABLE crm_prd_info loaded in % seconds', EXTRACT(EPOCH FROM (end_time - start_time));
		
		start_time = CLOCK_TIMESTAMP();
		TRUNCATE TABLE silver.crm_sales_details;
		INSERT INTO silver.crm_sales_details(sls_ord_num, sls_prd_key, sls_cust_id, sls_order_dt, sls_ship_dt, sls_due_dt, sls_sales, sls_quantity, sls_price)
		SELECT
		sls_ord_num, 
		sls_prd_key,
		sls_cust_id,
		CASE WHEN LENGTH(sls_order_dt::TEXT) <> 8 OR sls_order_dt = 0 THEN NULL
			 ELSE TO_DATE(CAST(sls_order_dt AS VARCHAR), 'YYYYMMDD')
		END AS sls_order_dt,
		CASE WHEN LENGTH(sls_ship_dt::TEXT) <> 8 OR sls_ship_dt = 0 THEN NULL
			 ELSE TO_DATE(CAST(sls_ship_dt AS VARCHAR), 'YYYYMMDD')
		END AS sls_ship_dt,
		CASE WHEN LENGTH(sls_due_dt::TEXT) <> 8 OR sls_due_dt = 0 THEN NULL
			 ELSE TO_DATE(CAST(sls_due_dt AS VARCHAR), 'YYYYMMDD')
		END AS sls_due_dt,		
		CASE WHEN sls_sales <=0 OR sls_sales IS NULL OR sls_sales != sls_quantity * ABS(sls_price) THEN sls_quantity * ABS(sls_price)
			ELSE sls_sales
		END as sls_sales,
		sls_quantity,
		CASE WHEN sls_price <= 0 OR sls_price IS NULL THEN sls_sales / NULLIF(sls_quantity, 0)
			 ELSE sls_price
		END sls_price
		FROM bronze.crm_sales_details;
		end_time = CLOCK_TIMESTAMP();
		RAISE NOTICE 'TABLE crm_sales_details loaded in % seconds', EXTRACT(EPOCH FROM (end_time - start_time));
		
		start_time = CLOCK_TIMESTAMP();
		TRUNCATE TABLE silver.erp_cust_az12;
		INSERT INTO silver.erp_cust_az12(cid, bdate, gen)
		SELECT 
		CASE WHEN LEFT(cid, 3) = 'NAS' THEN REPLACE(cid, 'NAS', '')
			ELSE cid
		END AS cid,
		CASE WHEN bdate > CURRENT_DATE THEN NULL
			ELSE bdate
		END AS bdate,
		CASE 
				WHEN UPPER(TRIM(gen)) IN ('M', 'MALE') THEN 'Male'
				WHEN UPPER(TRIM(gen)) IN ('F', 'FEMALE') THEN 'Female'
				ELSE 'N/A'
		END AS gen
		FROM bronze.erp_cust_az12;
		end_time = CLOCK_TIMESTAMP();
		RAISE NOTICE 'TABLE erp_cust_az12 loaded in % seconds', EXTRACT(EPOCH FROM (end_time - start_time));		
		
		start_time = CLOCK_TIMESTAMP();
		TRUNCATE TABLE silver.erp_loc_a101;
		INSERT INTO silver.erp_loc_a101 (cid, cntry)
		SELECT 
		REPLACE(cid, '-', '') as cid,
		CASE WHEN UPPER(TRIM(cntry)) IN ('USA','US') THEN 'United States'
			 WHEN UPPER(TRIM(cntry)) IN ('DE') THEN 'Germany'
			 WHEN TRIM(cntry) = '' OR TRIM(cntry) IS NULL THEN 'N/A'
			 ELSE TRIM(cntry)
		END cntry
		FROM bronze.erp_loc_a101;
		end_time = CLOCK_TIMESTAMP();
		RAISE NOTICE 'TABLE erp_loc_a101 loaded in % seconds', EXTRACT(EPOCH FROM (end_time - start_time));
		
		start_time = CLOCK_TIMESTAMP();
		TRUNCATE TABLE silver.erp_px_cat_g1v2;
		INSERT INTO silver.erp_px_cat_g1v2(id, cat, subcat, maintenance)
		SELECT 
		id, 
		cat,
		subcat,
		maintenance
		FROM bronze.erp_px_cat_g1v2;
		end_time = CLOCK_TIMESTAMP();
		RAISE NOTICE 'TABLE erp_px_cat_g1v2 loaded in % seconds', EXTRACT(EPOCH FROM (end_time - start_time));

		batch_end_time = CLOCK_TIMESTAMP();
		RAISE NOTICE 'Silver layer loaded in % seconds', EXTRACT(EPOCH FROM (batch_end_time - batch_start_time));		
	EXCEPTION
		WHEN OTHERS THEN
			RAISE NOTICE 'ERROR DETECTED: %', SQLERRM;
	END;
END;
$$;
