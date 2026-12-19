-- A1: account notices (a phone was signed out by an administrator). Like C5 they are delivered at
-- once and ignore the reminder setting, because they are about the account's security.
ALTER TABLE inbox DROP CONSTRAINT inbox_rule_check;
ALTER TABLE inbox ADD CONSTRAINT inbox_rule_check
    CHECK (rule IN ('C1', 'C2', 'C3', 'C4', 'C5', 'S1', 'S2', 'S3', 'A1'));
