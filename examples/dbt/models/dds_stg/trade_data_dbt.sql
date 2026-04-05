{{ 
config(
    materialized='table',
    engine="IcebergS3(
		"{{ var('iceberg.catalog_path') }}"/"{{ var('db.dds_stg_schema') }}"/"trade_data_dbt", 
		"{{ var('iceberg.access_key') }}", 
		"{{ var('ozone-secret-key') }}"
	) 
}}


SELECT asset
	, dt
	, open_price
	, high_price
	, low_price
	, close_price
	, trading_volume
	, src_processed_dttm
	, processed_dttm
FROM (
	SELECT *
		, ROW_NUMBER() OVER(PARTITION BY asset, dt ORDER BY src_processed_dttm DESC) AS rn
	FROM (
		SELECT 'BTC' AS asset
				, dt
				, open_price
				, high_price
				, low_price
				, close_price
				, trading_volume
				, processed_dttm AS src_processed_dttm
				, CURRENT_TIMESTAMP AS processed_dttm
		FROM {{ source('cryptocurrencies_project_raw', 'btc') }}
		WHERE dt >= "{{ var('processing.dt', 'current_date - 7') }}"
		UNION ALL
		SELECT 'ETH' AS asset
				, dt
				, open_price
				, high_price
				, low_price
				, close_price
				, trading_volume
				, processed_dttm AS src_processed_dttm
				, CURRENT_TIMESTAMP AS processed_dttm
		FROM {{ source('cryptocurrencies_project_raw', 'eth') }}
		WHERE dt >= "{{ var('processing.dt', 'current_date - 7') }}"
	) AS united_data
) AS dedubled_data
WHERE rn = 1
;
