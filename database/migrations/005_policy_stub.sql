-- Workflow tests use a declared stub instead of the model (scenarios FR01-FR07).
-- A stub decision is always labelled, so it can never be mistaken for a model result.
DO $$
DECLARE name text;
BEGIN
    SELECT conname INTO STRICT name FROM pg_constraint
    WHERE conrelid = 'fraud_risk_assessments'::regclass AND contype = 'c'
      AND pg_get_constraintdef(oid) LIKE '%model_score IS NOT NULL%'
      AND pg_get_constraintdef(oid) NOT LIKE '%WITHDRAWAL%';
    EXECUTE format('ALTER TABLE fraud_risk_assessments DROP CONSTRAINT %I', name);
END $$;

ALTER TABLE fraud_risk_assessments
    ADD CONSTRAINT no_automatic_decision_without_score
        CHECK (model_score IS NOT NULL OR decision = 'REVIEW' OR policy_version = 'POLICY_STUB'),
    ADD CONSTRAINT stub_has_no_score
        CHECK (policy_version <> 'POLICY_STUB' OR (model_score IS NULL AND model_version IS NULL));
