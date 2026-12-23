-- The load replaces all tables together, so readers never see an
-- empty or half-loaded table.

BEGIN TRANSACTION;
