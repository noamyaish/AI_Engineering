-- DRAFT shared with the team: fraud (Noam), offers and customer relations (Noam), read by Ontop (Stav).
-- The structure exists early so everyone can build against it. Owners may change it in a new migration.

-- ---------- Paid services and supplied history ----------
CREATE TABLE service_purchases (
    purchase_id       text PRIMARY KEY,
    event_id          text NOT NULL UNIQUE,
    operation_id      text NOT NULL UNIQUE REFERENCES operations,
    customer_id       text NOT NULL REFERENCES customers,
    product_id        text NOT NULL REFERENCES products,
    plan_id           text NOT NULL REFERENCES pricing_plans,
    branch_id         text NOT NULL REFERENCES branches,
    representative_id text NOT NULL REFERENCES service_representatives,
    purchased_at      timestamptz NOT NULL,
    billing_period    text NOT NULL,
    quantity          integer NOT NULL CHECK (quantity > 0),
    unit_price_agorot bigint NOT NULL CHECK (unit_price_agorot >= 0),
    total_agorot      bigint NOT NULL,
    status            text NOT NULL,
    source            text NOT NULL,
    recorded_at       timestamptz NOT NULL,
    CHECK (total_agorot = quantity * unit_price_agorot)
);

ALTER TABLE transfer_requests
    ADD FOREIGN KEY (service_purchase_id) REFERENCES service_purchases;

CREATE TABLE customer_products (
    assignment_id                 text PRIMARY KEY,
    customer_id                   text NOT NULL REFERENCES customers,
    product_id                    text NOT NULL REFERENCES products,
    plan_id                       text NOT NULL REFERENCES pricing_plans,
    effective_from                timestamptz NOT NULL,
    effective_to                  timestamptz,
    status                        text NOT NULL CHECK (status IN ('ACTIVE', 'SCHEDULED', 'ENDED')),
    catalog_version               text NOT NULL,
    terms_version                 text NOT NULL,
    source_offer_id               text,
    source_offer_version          integer,
    customer_acceptance_reference text,
    actor_rep_id                  text REFERENCES service_representatives,
    recorded_at                   timestamptz NOT NULL,
    row_version                   integer NOT NULL DEFAULT 1,
    EXCLUDE USING gist (customer_id WITH =, product_id WITH =,
                        tstzrange(effective_from, effective_to) WITH &&)
);

-- Monthly summary for reconciliation only. It is never an instruction to charge.
CREATE TABLE billing_history (
    billing_id                text PRIMARY KEY,
    customer_id               text NOT NULL REFERENCES customers,
    product_id                text NOT NULL REFERENCES products,
    assignment_id             text NOT NULL REFERENCES customer_products,
    plan_id                   text NOT NULL REFERENCES pricing_plans,
    billing_period            text NOT NULL,
    period_start              timestamptz NOT NULL,
    period_end                timestamptz NOT NULL,
    quantity                  integer NOT NULL,
    monthly_fee_agorot        bigint NOT NULL,
    included_quantity         integer NOT NULL,
    billable_quantity         integer NOT NULL,
    overage_unit_price_agorot bigint NOT NULL,
    usage_charge_agorot       bigint NOT NULL,
    total_charge_agorot       bigint NOT NULL,
    catalog_version           text NOT NULL,
    terms_version             text NOT NULL,
    calculated_at             timestamptz NOT NULL,
    UNIQUE (customer_id, product_id, billing_period)
);

-- ---------- Fraud ----------
CREATE TABLE fraud_risk_assessments (
    assessment_id            text PRIMARY KEY,
    operation_id             text NOT NULL,
    operation_type           text NOT NULL CHECK (operation_type IN ('TRANSFER', 'WITHDRAWAL')),
    operation_version        integer NOT NULL CHECK (operation_version > 0),
    assessment_phase         text NOT NULL CHECK (assessment_phase IN ('INITIATION', 'PRE_COMMIT')),
    evaluated_at             timestamptz NOT NULL,
    feature_cutoff_at        timestamptz,
    feature_snapshot_json    jsonb,
    feature_source_watermark timestamptz,
    feature_schema_version   text,
    model_version            text,
    model_score              double precision,
    policy_version           text NOT NULL,
    decision                 text NOT NULL CHECK (decision IN ('ALLOW', 'REVIEW', 'BLOCK')),
    reason_codes_json        jsonb NOT NULL DEFAULT '[]',
    correlation_id           text NOT NULL,
    idempotency_key          text NOT NULL UNIQUE,
    row_version              integer NOT NULL DEFAULT 1,
    FOREIGN KEY (operation_id, operation_type) REFERENCES operations (operation_id, operation_type),
    CHECK (feature_cutoff_at <= evaluated_at),
    -- Without a score there is no automatic decision. The model does not support withdrawals.
    CHECK (model_score IS NOT NULL OR decision = 'REVIEW'),
    CHECK (operation_type <> 'WITHDRAWAL'
           OR (decision = 'REVIEW' AND model_score IS NULL AND model_version IS NULL
               AND reason_codes_json ? 'UNSUPPORTED_OPERATION'))
);

CREATE TABLE fraud_reviews (
    review_id         text PRIMARY KEY,
    assessment_id     text NOT NULL UNIQUE REFERENCES fraud_risk_assessments,
    operation_id      text NOT NULL REFERENCES operations,
    operation_version integer NOT NULL CHECK (operation_version > 0),
    review_status     text NOT NULL DEFAULT 'OPEN' CHECK (review_status IN ('OPEN', 'RESOLVED')),
    created_at        timestamptz NOT NULL,
    resolved_at       timestamptz,
    reviewer_user_id  text REFERENCES app_users,
    reviewer_decision text CHECK (reviewer_decision IN ('ALLOW', 'BLOCK')),
    reason            text,
    correlation_id    text NOT NULL,
    row_version       integer NOT NULL DEFAULT 1,
    CHECK (CASE WHEN review_status = 'RESOLVED'
                THEN resolved_at IS NOT NULL AND reviewer_user_id IS NOT NULL
                     AND reviewer_decision IS NOT NULL AND length(trim(coalesce(reason, ''))) > 0
                ELSE resolved_at IS NULL AND reviewer_decision IS NULL END)
);

-- ---------- Offers ----------
CREATE TABLE offers (
    offer_id                      text NOT NULL,
    offer_version                 integer NOT NULL CHECK (offer_version > 0),
    offer_type                    text NOT NULL CHECK (offer_type IN ('SERVICE_PLAN', 'DEPOSIT')),
    customer_id                   text NOT NULL REFERENCES customers,
    status                        text NOT NULL CHECK (status IN ('DRAFT', 'PENDING_REP_REVIEW',
        'REP_REJECTED', 'APPROVED_FOR_CUSTOMER', 'AWAITING_CUSTOMER', 'CUSTOMER_ACCEPTED',
        'CUSTOMER_DECLINED', 'NO_RESPONSE', 'EXPIRED', 'CHANGE_SCHEDULED')),
    -- Service plan offer
    product_id                    text REFERENCES products,
    current_assignment_id         text REFERENCES customer_products,
    expected_assignment_version   integer,
    current_plan_id               text REFERENCES pricing_plans,
    proposed_plan_id              text REFERENCES pricing_plans,
    forecast_quantity             integer CHECK (forecast_quantity >= 0),
    forecast_basis                text,
    current_cost_agorot           bigint,
    proposed_cost_agorot          bigint,
    effective_at                  timestamptz,
    -- Deposit offer
    deposit_product_id            text,
    deposit_product_version       text,
    principal_agorot              bigint CHECK (principal_agorot > 0),
    expected_interest_agorot      bigint CHECK (expected_interest_agorot >= 0),
    liquidity_preference_version  integer,
    -- Evidence
    catalog_version               text,
    terms_version                 text NOT NULL,
    policy_version                text NOT NULL,
    trigger_rule                  text NOT NULL,
    source_document_ids           jsonb NOT NULL DEFAULT '[]',
    evidence_ids                  jsonb NOT NULL DEFAULT '[]',
    assumptions                   jsonb NOT NULL DEFAULT '{}',
    calculation                   jsonb NOT NULL DEFAULT '{}',
    created_at                    timestamptz NOT NULL,
    expires_at                    timestamptz NOT NULL,
    row_version                   integer NOT NULL DEFAULT 1,
    PRIMARY KEY (offer_id, offer_version),
    FOREIGN KEY (deposit_product_id, deposit_product_version) REFERENCES deposit_products,
    FOREIGN KEY (customer_id, liquidity_preference_version) REFERENCES liquidity_preferences,
    -- Transfers are free for the sender, so P01 packages are never offered.
    CHECK (product_id IS DISTINCT FROM 'P01'),
    CHECK (CASE offer_type
        WHEN 'SERVICE_PLAN' THEN product_id IS NOT NULL AND current_assignment_id IS NOT NULL
            AND expected_assignment_version IS NOT NULL AND proposed_plan_id IS NOT NULL
            AND deposit_product_id IS NULL
        ELSE deposit_product_id IS NOT NULL AND deposit_product_version IS NOT NULL
            AND principal_agorot IS NOT NULL AND product_id IS NULL END)
);

ALTER TABLE deposit_positions
    ADD FOREIGN KEY (source_offer_id, source_offer_version) REFERENCES offers;
ALTER TABLE customer_products
    ADD FOREIGN KEY (source_offer_id, source_offer_version) REFERENCES offers;

CREATE TABLE human_decisions (
    decision_id          text PRIMARY KEY,
    offer_id             text NOT NULL,
    offer_version        integer NOT NULL,
    actor_type           text NOT NULL CHECK (actor_type IN ('REP', 'CUSTOMER', 'SYSTEM')),
    actor_id             text NOT NULL REFERENCES app_users,
    decision             text NOT NULL,
    reason               text,
    decided_at           timestamptz NOT NULL,
    evidence_reference   text NOT NULL UNIQUE,
    follow_up_permission text NOT NULL DEFAULT 'UNKNOWN'
        CHECK (follow_up_permission IN ('UNKNOWN', 'ALLOWED', 'DENIED')),
    do_not_contact       boolean,
    FOREIGN KEY (offer_id, offer_version) REFERENCES offers,
    UNIQUE (offer_id, offer_version, actor_type),
    CHECK ((actor_type, decision) IN (('REP', 'REP_APPROVED'), ('REP', 'REP_REJECTED'),
        ('CUSTOMER', 'CUSTOMER_ACCEPTED'), ('CUSTOMER', 'CUSTOMER_DECLINED'), ('SYSTEM', 'NO_RESPONSE')))
);

CREATE TABLE plan_change_orders (
    change_order_id               text PRIMARY KEY,
    operation_id                  text NOT NULL UNIQUE REFERENCES operations,
    customer_id                   text NOT NULL REFERENCES customers,
    product_id                    text NOT NULL REFERENCES products,
    old_assignment_id             text NOT NULL REFERENCES customer_products,
    new_assignment_id             text NOT NULL UNIQUE,
    old_plan_id                   text NOT NULL REFERENCES pricing_plans,
    new_plan_id                   text NOT NULL REFERENCES pricing_plans,
    offer_id                      text NOT NULL,
    offer_version                 integer NOT NULL,
    customer_acceptance_reference text NOT NULL REFERENCES human_decisions (evidence_reference),
    actor_rep_id                  text NOT NULL REFERENCES service_representatives,
    expected_assignment_version   integer NOT NULL,
    effective_at                  timestamptz NOT NULL,
    status                        text NOT NULL
        CHECK (status IN ('SCHEDULED', 'APPLIED', 'CANCELLED', 'FAILED')),
    requested_at                  timestamptz NOT NULL,
    applied_at                    timestamptz,
    catalog_version               text NOT NULL,
    terms_version                 text NOT NULL,
    FOREIGN KEY (offer_id, offer_version) REFERENCES offers,
    CHECK ((status = 'APPLIED') = (applied_at IS NOT NULL))
);

-- ---------- Customer relations ----------
CREATE TABLE service_cases (
    service_case_id                      text PRIMARY KEY,
    customer_id                          text NOT NULL REFERENCES customers,
    branch_id                            text NOT NULL REFERENCES branches,
    assigned_representative_id           text NOT NULL REFERENCES service_representatives,
    related_purchase_id                  text REFERENCES service_purchases,
    case_type                            text NOT NULL,
    status                               text NOT NULL,
    priority                             text NOT NULL,
    subject                              text NOT NULL,
    description                          text NOT NULL,
    opened_at                            timestamptz NOT NULL,
    resolved_at                          timestamptz,
    requires_resolution_before_marketing boolean NOT NULL
);

-- Append-only history. The latest row per customer and purpose is the one in force.
CREATE TABLE contact_consents (
    consent_id         text PRIMARY KEY,
    customer_id        text NOT NULL REFERENCES customers,
    purpose            text NOT NULL CHECK (purpose IN ('SERVICE', 'RETENTION', 'PRODUCT_OFFER')),
    permission         text NOT NULL CHECK (permission IN ('UNKNOWN', 'ALLOWED', 'DENIED')),
    do_not_contact     boolean NOT NULL DEFAULT false,
    recorded_at        timestamptz NOT NULL,
    recorded_by        text NOT NULL REFERENCES app_users,
    evidence_reference text NOT NULL
);
CREATE TRIGGER append_only BEFORE UPDATE OR DELETE OR TRUNCATE ON contact_consents
    FOR EACH STATEMENT EXECUTE FUNCTION reject_change();

CREATE TABLE retention_cases (
    retention_case_id         text PRIMARY KEY,
    customer_id               text NOT NULL REFERENCES customers,
    branch_id                 text NOT NULL REFERENCES branches,
    assigned_retention_rep_id text REFERENCES retention_representatives,
    offer_id                  text NOT NULL,
    offer_version             integer NOT NULL,
    reason_code               text NOT NULL,
    decline_reason            text,
    case_status               text NOT NULL CHECK (case_status IN
        ('OPEN', 'WAITING_CONTACT_PERMISSION', 'CONTACT_BLOCKED', 'IN_PROGRESS', 'CLOSED')),
    follow_up_permission      text NOT NULL CHECK (follow_up_permission IN ('UNKNOWN', 'ALLOWED', 'DENIED')),
    do_not_contact            boolean NOT NULL,
    preferred_channel         text NOT NULL,
    requested_callback_at     timestamptz,
    due_at                    timestamptz,
    created_at                timestamptz NOT NULL,
    updated_at                timestamptz NOT NULL,
    service_summary           text NOT NULL,
    FOREIGN KEY (offer_id, offer_version) REFERENCES offers,
    CHECK (case_status NOT IN ('OPEN', 'IN_PROGRESS')
           OR (follow_up_permission = 'ALLOWED' AND NOT do_not_contact))
);

CREATE TABLE customer_interactions (
    interaction_id    text PRIMARY KEY,
    customer_id       text NOT NULL REFERENCES customers,
    representative_id text NOT NULL REFERENCES service_representatives,
    related_offer_id  text,
    offer_version     integer,
    purpose           text NOT NULL CHECK (purpose IN ('SERVICE', 'RETENTION', 'PRODUCT_OFFER')),
    channel           text NOT NULL CHECK (channel IN ('SIMULATED_APP', 'PHONE_SIMULATION')),
    consent_reference text REFERENCES contact_consents,
    occurred_at       timestamptz NOT NULL,
    outcome           text NOT NULL,
    summary           text NOT NULL,
    FOREIGN KEY (related_offer_id, offer_version) REFERENCES offers,
    CHECK ((related_offer_id IS NULL) = (offer_version IS NULL))
);

CREATE TABLE follow_up_tasks (
    follow_up_id          text PRIMARY KEY,
    customer_id           text NOT NULL REFERENCES customers,
    assigned_rep_id       text NOT NULL REFERENCES service_representatives,
    source_interaction_id text REFERENCES customer_interactions,
    source_offer_id       text,
    source_offer_version  integer,
    purpose               text NOT NULL CHECK (purpose IN ('SERVICE', 'RETENTION', 'PRODUCT_OFFER')),
    due_at                timestamptz NOT NULL,
    status                text NOT NULL
        CHECK (status IN ('OPEN', 'WAITING_CONTACT_PERMISSION', 'DONE', 'CANCELLED')),
    completed_at          timestamptz,
    outcome               text,
    row_version           integer NOT NULL DEFAULT 1,
    FOREIGN KEY (source_offer_id, source_offer_version) REFERENCES offers,
    CHECK ((source_offer_id IS NULL) = (source_offer_version IS NULL)),
    CHECK (source_interaction_id IS NOT NULL OR source_offer_id IS NOT NULL),
    CHECK (status <> 'DONE' OR (completed_at IS NOT NULL AND outcome IS NOT NULL))
);

DO $$
DECLARE t text;
BEGIN
    FOREACH t IN ARRAY ARRAY['customer_products', 'fraud_risk_assessments', 'fraud_reviews',
                             'offers', 'follow_up_tasks'] LOOP
        EXECUTE format('CREATE TRIGGER row_version BEFORE UPDATE ON %I
                        FOR EACH ROW EXECUTE FUNCTION bump_row_version()', t);
    END LOOP;
END $$;
