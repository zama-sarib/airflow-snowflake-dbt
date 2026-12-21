CREATE STAGE IF NOT EXISTS {{ database }}.{{ schema }}.{{ stage }}
  FILE_FORMAT = (
    TYPE = 'CSV'
    FIELD_OPTIONALLY_ENCLOSED_BY = '"'
    SKIP_HEADER = 1
  )
  COPY_OPTIONS = (ON_ERROR = 'CONTINUE');