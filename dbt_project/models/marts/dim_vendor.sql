{{ config(materialized='table') }}

select * from (
    values
        (1, 'Creative Mobile Technologies'),
        (2, 'Curb Mobility')
) as t(vendor_id, vendor_name)
