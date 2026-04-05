{{ 
config(
    materialized='table',
    engine="IcebergS3(
		"{{ var('iceberg.catalog_path') }}"/"{{ var('db.dds_schema') }}"/"trade_data_dbt", 
		"{{ var('iceberg.access_key') }}", 
		"{{ var('ozone-secret-key') }}"
	) 
}}


SELECT *
FROM {{ source('dds_stg', 'trade_data_dbt') }}
;
