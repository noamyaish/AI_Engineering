-- Reference data: people, products, plans and versioned policies.
-- Money is BIGINT agorot. Time is TIMESTAMPTZ (UTC). Validity windows are [from, to).

CREATE EXTENSION IF NOT EXISTS btree_gist;

CREATE TABLE branches (
    branch_id     text PRIMARY KEY,
    branch_name   text NOT NULL,
    manager_id    text NOT NULL,
    manager_name  text NOT NULL,
    manager_email text NOT NULL
);

CREATE TABLE service_representatives (
    representative_id   text PRIMARY KEY,
    representative_name text NOT NULL,
    email               text NOT NULL,
    branch_id           text NOT NULL REFERENCES branches,
    manager_id          text NOT NULL,
    active              boolean NOT NULL
);

CREATE TABLE retention_representatives (
    representative_id text PRIMARY KEY REFERENCES service_representatives,
    branch_id         text NOT NULL REFERENCES branches,
    skill             text NOT NULL,
    routing_priority  integer NOT NULL,
    active            boolean NOT NULL
);

CREATE TABLE products (
    product_id        text PRIMARY KEY,
    product_name      text NOT NULL,
    product_type      text NOT NULL,
    unit_name         text NOT NULL,
    unit_price_agorot bigint NOT NULL CHECK (unit_price_agorot >= 0),
    currency          text NOT NULL CHECK (currency = 'ILS'),
    catalog_version   text NOT NULL,
    terms_version     text NOT NULL,
    valid_from        date NOT NULL,
    valid_to          date NOT NULL,
    active            boolean NOT NULL
);

CREATE TABLE pricing_plans (
    plan_id                   text PRIMARY KEY,
    plan_name                 text NOT NULL,
    pricing_mode              text NOT NULL,
    covered_product_id        text REFERENCES products,
    monthly_fee_agorot        bigint NOT NULL CHECK (monthly_fee_agorot >= 0),
    included_quantity         integer NOT NULL CHECK (included_quantity >= 0),
    overage_unit_price_agorot bigint CHECK (overage_unit_price_agorot >= 0),
    billing_period            text NOT NULL,
    cancellation_policy       text NOT NULL,
    commitment_months         integer NOT NULL,
    eligibility_rule          text NOT NULL,
    exclusivity_rule          text NOT NULL,
    negotiable_price          boolean NOT NULL,
    currency                  text NOT NULL CHECK (currency = 'ILS'),
    catalog_version           text NOT NULL,
    terms_version             text NOT NULL,
    valid_from                date NOT NULL,
    valid_to                  date NOT NULL,
    active                    boolean NOT NULL
);

CREATE TABLE customers (
    customer_id                   text PRIMARY KEY,
    customer_name                 text NOT NULL,
    email                         text NOT NULL,
    branch_id                     text NOT NULL REFERENCES branches,
    assigned_representative_id    text NOT NULL REFERENCES service_representatives,
    account_status                text NOT NULL,
    marketing_consent             boolean NOT NULL,
    marketing_consent_recorded_at timestamptz NOT NULL,
    marketing_consent_scope       text NOT NULL,
    preferred_channel             text NOT NULL,
    commitment_preference         text NOT NULL,
    expected_monthly_transfers    integer CHECK (expected_monthly_transfers >= 0),
    declared_preference_text      text,
    preference_recorded_at        timestamptz,
    baseline_pricing_plan_id      text NOT NULL REFERENCES pricing_plans
);

-- Test identities. Authentication belongs to the server; services trust only a verified user_id.
CREATE TABLE app_users (
    user_id           text PRIMARY KEY,
    role              text NOT NULL
        CHECK (role IN ('CUSTOMER', 'REPRESENTATIVE', 'FRAUD_REVIEWER', 'ADMIN', 'SYSTEM')),
    customer_id       text UNIQUE REFERENCES customers,
    representative_id text UNIQUE REFERENCES service_representatives,
    active            boolean NOT NULL DEFAULT true,
    CHECK ((role = 'CUSTOMER') = (customer_id IS NOT NULL)),
    CHECK ((role = 'REPRESENTATIVE') = (representative_id IS NOT NULL))
);

CREATE TABLE deposit_products (
    deposit_product_id       text NOT NULL,
    product_version          text NOT NULL,
    product_name             text NOT NULL,
    currency                 text NOT NULL CHECK (currency = 'ILS'),
    term_days                integer NOT NULL CHECK (term_days > 0),
    annual_rate_bps          integer NOT NULL CHECK (annual_rate_bps >= 0),
    min_principal_agorot     bigint NOT NULL CHECK (min_principal_agorot > 0),
    max_principal_agorot     bigint NOT NULL,
    interest_method          text NOT NULL,
    rounding_mode            text NOT NULL,
    early_withdrawal_allowed boolean NOT NULL,
    auto_renewal             boolean NOT NULL,
    simulated_tax_rate_bps   integer NOT NULL,
    rate_fixed_at_open       boolean NOT NULL,
    eligible_account_status  text NOT NULL,
    valid_from               date NOT NULL,
    valid_to                 date NOT NULL,
    active                   boolean NOT NULL,
    PRIMARY KEY (deposit_product_id, product_version),
    CHECK (max_principal_agorot >= min_principal_agorot)
);

-- NULL means "not known", never zero and never consent.
CREATE TABLE liquidity_preferences (
    customer_id                                text NOT NULL REFERENCES customers,
    preference_version                         integer NOT NULL CHECK (preference_version > 0),
    recorded_at                                timestamptz NOT NULL,
    minimum_liquid_balance_agorot              bigint CHECK (minimum_liquid_balance_agorot >= 0),
    allow_locked_deposit                       boolean,
    max_lock_days                              integer CHECK (max_lock_days >= 0),
    known_upcoming_obligation_agorot           bigint CHECK (known_upcoming_obligation_agorot >= 0),
    known_obligation_due_at                    timestamptz,
    liquidity_floor_excludes_known_obligations boolean,
    source                                     text NOT NULL,
    statement_he                               text,
    PRIMARY KEY (customer_id, preference_version)
);

CREATE TABLE device_contact_snapshots (
    phone_contacts_snapshot_id  text PRIMARY KEY,
    customer_id                 text NOT NULL REFERENCES customers,
    phone_contacts_count        integer CHECK (phone_contacts_count >= 0),
    phone_contacts_status       text NOT NULL
        CHECK (phone_contacts_status IN ('OBSERVED', 'PERMISSION_DENIED', 'UNAVAILABLE')),
    phone_contacts_source       text NOT NULL,
    phone_contacts_observed_at  timestamptz NOT NULL,
    phone_contacts_available_at timestamptz NOT NULL,
    CHECK ((phone_contacts_status = 'OBSERVED') = (phone_contacts_count IS NOT NULL)),
    CHECK (phone_contacts_observed_at <= phone_contacts_available_at)
);

CREATE TABLE fee_policy_versions (
    fee_policy_version                     text PRIMARY KEY,
    pricing_profile                        text NOT NULL,
    effective_from                         timestamptz NOT NULL,
    effective_to                           timestamptz,
    business_timezone                      text NOT NULL,
    sender_fee_agorot                      bigint NOT NULL CHECK (sender_fee_agorot >= 0),
    recipient_annual_free_threshold_agorot bigint NOT NULL,
    recipient_fee_rate                     numeric(9, 6) NOT NULL CHECK (recipient_fee_rate BETWEEN 0 AND 1),
    rounding_mode                          text NOT NULL,
    collection_day_of_month                integer NOT NULL,
    collection_local_time                  time NOT NULL,
    default_collection_method              text NOT NULL,
    source_url                             text NOT NULL,
    verification_status                    text NOT NULL,
    source_note_he                         text,
    EXCLUDE USING gist (pricing_profile WITH =, tstzrange(effective_from, effective_to) WITH &&)
);

CREATE TABLE activity_limit_versions (
    activity_limit_version           text PRIMARY KEY,
    pricing_profile                  text NOT NULL,
    effective_from                   timestamptz NOT NULL,
    effective_to                     timestamptz,
    business_timezone                text NOT NULL,
    daily_send_limit_agorot          bigint NOT NULL,
    monthly_send_limit_agorot        bigint NOT NULL,
    first_posted_window_hours        integer NOT NULL,
    first_posted_window_limit_agorot bigint NOT NULL,
    annual_receive_limit_agorot      bigint NOT NULL,
    max_total_funds_agorot           bigint NOT NULL,
    verification_status              text NOT NULL,
    source_url                       text NOT NULL,
    source_note_he                   text,
    EXCLUDE USING gist (pricing_profile WITH =, tstzrange(effective_from, effective_to) WITH &&)
);
