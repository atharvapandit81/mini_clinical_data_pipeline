-- Unity Catalog Dynamic Column Masking & Row Filter Reference (Databricks Free Edition)
-- Apply in SQL Editor after registering Bronze/Silver/Gold tables in `dev` catalog.

CREATE OR REPLACE FUNCTION dev.security.mask_ssn_token(token STRING)
RETURN CASE
  WHEN is_account_group_member('clinical_privileged') THEN token
  ELSE CONCAT('tok_****', RIGHT(token, 4))
END;

ALTER TABLE dev.silver.patients
  ALTER COLUMN ssn_token SET MASK dev.security.mask_ssn_token;

-- Example Row Filter limiting analysts to a single state / tenant:
CREATE OR REPLACE FUNCTION dev.security.state_row_filter(state_val STRING)
RETURN is_account_group_member('platform_admins') OR state_val = 'Massachusetts';

ALTER TABLE dev.silver.patients
  SET ROW FILTER dev.security.state_row_filter ON (state);
