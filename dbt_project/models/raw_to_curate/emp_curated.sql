{{
    config(
        materialized='incremental',
        incremental_strategy='append'
    )
}}

SELECT
    EMP_ID,
    JOINING_DATE,
    UPPER(EMP_NAME) AS EMP_NAME,
    UPPER(DEPARTMENT) AS DEPARTMENT,
    CAST(SALARY * 1.5 AS NUMBER(18,2)) AS SALARY
FROM {{ source('employee', 'emp_raw') }}