-- One table per money flow. Field names follow the course data dictionary.

-- ---------- Transfers ----------
CREATE TABLE transfer_requests (
    transfer_request_id    text PRIMARY KEY,
    operation_id           text NOT NULL UNIQUE REFERENCES operations,
    transfer_version       integer NOT NULL DEFAULT 1 CHECK (transfer_version > 0),
    pricing_profile        text NOT NULL CHECK (pricing_profile IN ('LEGACY_SERVICE_LAB', 'BIT_P2P')),
    sender_customer_id     text NOT NULL REFERENCES customers,
    sender_wallet_id       text NOT NULL,
    receiver_customer_id   text NOT NULL REFERENCES customers,
    receiver_wallet_id     text NOT NULL,
    amount_agorot          bigint NOT NULL CHECK (amount_agorot > 0),
    quoted_fee_agorot      bigint NOT NULL DEFAULT 0 CHECK (quoted_fee_agorot >= 0),
    currency               text NOT NULL DEFAULT 'ILS' CHECK (currency = 'ILS'),
    status                 text NOT NULL CHECK (status IN ('PENDING_RECIPIENT', 'REVIEW_REQUIRED',
        'POSTED', 'REJECTED', 'CANCELLED', 'EXPIRED', 'BLOCKED')),
    created_at             timestamptz NOT NULL,
    expires_at             timestamptz,
    funding_source_type    text NOT NULL DEFAULT 'WALLET'
        CHECK (funding_source_type IN ('WALLET', 'CARD', 'DEPOSIT')),
    funding_source_id      text,
    funding_operation_id   text REFERENCES operations,
    -- The recipient approves this quote. A changed cost needs a new version and a new approval.
    fee_policy_version                           text REFERENCES fee_policy_versions,
    activity_limit_version                       text REFERENCES activity_limit_versions,
    recipient_fee_quote_version                  integer CHECK (recipient_fee_quote_version > 0),
    recipient_fee_quoted_at                      timestamptz,
    recipient_fee_quote_business_year            integer,
    recipient_annual_received_before_quote_agorot bigint,
    recipient_taxable_increment_quote_agorot     bigint,
    recipient_fee_quote_agorot                   bigint CHECK (recipient_fee_quote_agorot >= 0),
    posted_transaction_id  text UNIQUE REFERENCES ledger_transactions,
    posted_at              timestamptz,
    status_reason          text,
    service_purchase_id    text UNIQUE,  -- supplied history only
    row_version            integer NOT NULL DEFAULT 1,
    FOREIGN KEY (sender_wallet_id, sender_customer_id) REFERENCES accounts (account_id, customer_id),
    FOREIGN KEY (receiver_wallet_id, receiver_customer_id) REFERENCES accounts (account_id, customer_id),
    CHECK (sender_customer_id <> receiver_customer_id),
    CHECK ((status = 'POSTED') = (posted_transaction_id IS NOT NULL AND posted_at IS NOT NULL)),
    CHECK (pricing_profile <> 'BIT_P2P'
           OR (quoted_fee_agorot = 0 AND expires_at IS NOT NULL AND service_purchase_id IS NULL
               AND fee_policy_version IS NOT NULL AND activity_limit_version IS NOT NULL
               AND recipient_fee_quote_version IS NOT NULL AND recipient_fee_quote_agorot IS NOT NULL))
);
CREATE INDEX transfers_by_sender ON transfer_requests (sender_customer_id, created_at);
CREATE INDEX transfers_by_receiver ON transfer_requests (receiver_customer_id, created_at);

-- A request moves no money and creates no hold. PAID only once its transfer is POSTED.
CREATE TABLE payment_requests (
    payment_request_id    text PRIMARY KEY,
    operation_id          text NOT NULL UNIQUE REFERENCES operations,
    request_version       integer NOT NULL DEFAULT 1 CHECK (request_version > 0),
    requester_customer_id text NOT NULL REFERENCES customers,
    payer_customer_id     text NOT NULL REFERENCES customers,
    amount_agorot         bigint NOT NULL CHECK (amount_agorot > 0),
    currency              text NOT NULL DEFAULT 'ILS' CHECK (currency = 'ILS'),
    note                  text,
    status                text NOT NULL CHECK (status IN
        ('PENDING_PAYER', 'TRANSFER_CREATED', 'PAID', 'REJECTED', 'CANCELLED', 'EXPIRED')),
    transfer_request_id   text UNIQUE REFERENCES transfer_requests,
    created_at            timestamptz NOT NULL,
    expires_at            timestamptz NOT NULL,
    row_version           integer NOT NULL DEFAULT 1,
    CHECK (requester_customer_id <> payer_customer_id),
    CHECK (status NOT IN ('TRANSFER_CREATED', 'PAID') OR transfer_request_id IS NOT NULL)
);

-- ---------- Withdrawals ----------
CREATE TABLE withdrawal_requests (
    withdrawal_request_id      text PRIMARY KEY,
    operation_id               text NOT NULL UNIQUE REFERENCES operations,
    withdrawal_version         integer NOT NULL DEFAULT 1 CHECK (withdrawal_version > 0),
    customer_id                text NOT NULL REFERENCES customers,
    wallet_id                  text NOT NULL,
    amount_agorot              bigint NOT NULL CHECK (amount_agorot > 0),
    quoted_fee_agorot          bigint NOT NULL DEFAULT 0 CHECK (quoted_fee_agorot = 0),
    currency                   text NOT NULL DEFAULT 'ILS' CHECK (currency = 'ILS'),
    destination_system_account text NOT NULL DEFAULT 'SYS-WITHDRAWAL-EXTERNAL'
        REFERENCES accounts CHECK (destination_system_account = 'SYS-WITHDRAWAL-EXTERNAL'),
    funding_source_type        text NOT NULL DEFAULT 'WALLET'
        CHECK (funding_source_type IN ('WALLET', 'CARD', 'DEPOSIT')),
    funding_source_id          text,
    funding_operation_id       text REFERENCES operations,
    status                     text NOT NULL CHECK (status IN ('AWAITING_CONFIRMATION',
        'REVIEW_REQUIRED', 'POSTED', 'REJECTED', 'CANCELLED', 'EXPIRED')),
    created_at                 timestamptz NOT NULL,
    expires_at                 timestamptz NOT NULL,
    posted_transaction_id      text UNIQUE REFERENCES ledger_transactions,
    posted_at                  timestamptz,
    status_reason              text,
    row_version                integer NOT NULL DEFAULT 1,
    FOREIGN KEY (wallet_id, customer_id) REFERENCES accounts (account_id, customer_id),
    CHECK ((status = 'POSTED') = (posted_transaction_id IS NOT NULL AND posted_at IS NOT NULL))
);

-- ---------- Simulated cards ----------
CREATE TABLE synthetic_cards (
    card_id             text PRIMARY KEY,
    customer_id         text NOT NULL REFERENCES customers,
    card_token          text NOT NULL UNIQUE,
    status              text NOT NULL CHECK (status IN ('ACTIVE', 'INACTIVE')),
    currency            text NOT NULL CHECK (currency = 'ILS'),
    credit_limit_agorot bigint NOT NULL CHECK (credit_limit_agorot >= 0),
    used_credit_agorot  bigint NOT NULL DEFAULT 0 CHECK (used_credit_agorot >= 0),
    held_credit_agorot  bigint NOT NULL DEFAULT 0 CHECK (held_credit_agorot >= 0),
    recorded_at         timestamptz NOT NULL,
    source              text NOT NULL,
    row_version         integer NOT NULL DEFAULT 1,
    UNIQUE (card_id, customer_id),
    CHECK (used_credit_agorot + held_credit_agorot <= credit_limit_agorot)
);

CREATE TABLE card_funding_requests (
    card_funding_request_id         text PRIMARY KEY,
    operation_id                    text NOT NULL UNIQUE REFERENCES operations,
    funding_version                 integer NOT NULL DEFAULT 1 CHECK (funding_version > 0),
    customer_id                     text NOT NULL REFERENCES customers,
    wallet_id                       text NOT NULL,
    card_id                         text NOT NULL,
    amount_agorot                   bigint NOT NULL CHECK (amount_agorot > 0),
    currency                        text NOT NULL DEFAULT 'ILS' CHECK (currency = 'ILS'),
    status                          text NOT NULL CHECK (status IN ('AWAITING_CONFIRMATION',
        'PENDING_GATEWAY', 'RECONCILIATION_REQUIRED', 'GATEWAY_CONFIRMED', 'POSTED',
        'DECLINED', 'CANCELLED', 'EXPIRED')),
    created_at                      timestamptz NOT NULL,
    expires_at                      timestamptz NOT NULL,
    reserved_credit_agorot          bigint NOT NULL DEFAULT 0,
    wallet_capacity_reserved_agorot bigint NOT NULL DEFAULT 0,
    gateway_idempotency_key         text NOT NULL UNIQUE,
    gateway_reference               text UNIQUE,
    gateway_status                  text NOT NULL DEFAULT 'NOT_REQUESTED' CHECK (gateway_status IN
        ('NOT_REQUESTED', 'PENDING', 'CONFIRMED', 'DECLINED', 'UNKNOWN')),
    gateway_confirmed_at            timestamptz,
    gateway_decline_reason          text,
    posted_transaction_id           text UNIQUE REFERENCES ledger_transactions,
    posted_at                       timestamptz,
    row_version                     integer NOT NULL DEFAULT 1,
    FOREIGN KEY (wallet_id, customer_id) REFERENCES accounts (account_id, customer_id),
    FOREIGN KEY (card_id, customer_id) REFERENCES synthetic_cards (card_id, customer_id),
    CHECK ((status = 'POSTED') = (posted_transaction_id IS NOT NULL AND posted_at IS NOT NULL)),
    -- Credit and capacity stay reserved until the gateway result is known and recorded.
    CHECK (CASE WHEN status IN ('PENDING_GATEWAY', 'RECONCILIATION_REQUIRED', 'GATEWAY_CONFIRMED')
                THEN reserved_credit_agorot = amount_agorot
                     AND wallet_capacity_reserved_agorot = amount_agorot
                ELSE reserved_credit_agorot = 0 AND wallet_capacity_reserved_agorot = 0 END),
    CHECK (status NOT IN ('GATEWAY_CONFIRMED', 'POSTED')
           OR (gateway_status = 'CONFIRMED' AND gateway_reference IS NOT NULL
               AND gateway_confirmed_at IS NOT NULL))
);

-- ---------- Deposits ----------
CREATE TABLE deposit_positions (
    deposit_position_id               text PRIMARY KEY,
    customer_id                       text NOT NULL REFERENCES customers,
    wallet_id                         text NOT NULL,
    deposit_product_id                text NOT NULL,
    product_version                   text NOT NULL,
    principal_agorot                  bigint NOT NULL CHECK (principal_agorot > 0),
    annual_rate_bps                   integer NOT NULL CHECK (annual_rate_bps >= 0),
    term_days                         integer NOT NULL CHECK (term_days > 0),
    maturity_interest_agorot          bigint NOT NULL CHECK (maturity_interest_agorot >= 0),
    currency                          text NOT NULL DEFAULT 'ILS' CHECK (currency = 'ILS'),
    status                            text NOT NULL CHECK (status IN ('OPEN', 'MATURED')),
    opened_at                         timestamptz NOT NULL,
    matures_at                        timestamptz NOT NULL,
    closed_at                         timestamptz,
    source_offer_id                   text NOT NULL,
    source_offer_version              integer NOT NULL,
    representative_approval_reference text NOT NULL,
    customer_acceptance_reference     text NOT NULL,
    actor_rep_id                      text NOT NULL REFERENCES service_representatives,
    created_by_actor_id               text NOT NULL REFERENCES app_users,
    liquidity_preference_version      integer NOT NULL,
    opening_operation_id              text NOT NULL UNIQUE REFERENCES operations,
    opening_transaction_id            text NOT NULL UNIQUE REFERENCES ledger_transactions,
    maturity_operation_id             text UNIQUE REFERENCES operations,
    maturity_transaction_id           text UNIQUE REFERENCES ledger_transactions,
    row_version                       integer NOT NULL DEFAULT 1,
    FOREIGN KEY (wallet_id, customer_id) REFERENCES accounts (account_id, customer_id),
    FOREIGN KEY (deposit_product_id, product_version) REFERENCES deposit_products,
    FOREIGN KEY (customer_id, liquidity_preference_version) REFERENCES liquidity_preferences,
    CHECK (matures_at = opened_at + make_interval(hours => term_days * 24)),
    CHECK (CASE WHEN status = 'MATURED'
                THEN closed_at >= matures_at AND maturity_operation_id IS NOT NULL
                     AND maturity_transaction_id IS NOT NULL
                ELSE closed_at IS NULL AND maturity_operation_id IS NULL
                     AND maturity_transaction_id IS NULL END)
);

-- ---------- Limits ----------
-- Completed BIT_P2P activity. period_key is Israel time: 2026-12-26, 2026-12 or 2026.
CREATE TABLE activity_counters (
    customer_id     text NOT NULL REFERENCES customers,
    pricing_profile text NOT NULL CHECK (pricing_profile = 'BIT_P2P'),
    counter_type    text NOT NULL CHECK (counter_type IN ('SEND_DAY', 'SEND_MONTH', 'RECEIVE_YEAR')),
    period_key      text NOT NULL,
    amount_agorot   bigint NOT NULL DEFAULT 0 CHECK (amount_agorot >= 0),
    PRIMARY KEY (customer_id, pricing_profile, counter_type, period_key)
);

-- The first 24 hours start at the first completed transfer.
CREATE TABLE first_transfer_windows (
    customer_id     text NOT NULL REFERENCES customers,
    pricing_profile text NOT NULL CHECK (pricing_profile = 'BIT_P2P'),
    started_at      timestamptz NOT NULL,
    ends_at         timestamptz NOT NULL CHECK (ends_at > started_at),
    amount_agorot   bigint NOT NULL CHECK (amount_agorot > 0),
    PRIMARY KEY (customer_id, pricing_profile)
);

-- Commitments of pending transfers, so parallel requests cannot pass a limit together.
CREATE TABLE limit_reservations (
    operation_id  text NOT NULL REFERENCES operations,
    customer_id   text NOT NULL REFERENCES customers,
    direction     text NOT NULL CHECK (direction IN ('SEND', 'RECEIVE')),
    amount_agorot bigint NOT NULL CHECK (amount_agorot > 0),
    status        text NOT NULL DEFAULT 'ACTIVE' CHECK (status IN ('ACTIVE', 'CONSUMED', 'RELEASED')),
    created_at    timestamptz NOT NULL,
    expires_at    timestamptz NOT NULL,
    PRIMARY KEY (operation_id, direction)
);
CREATE INDEX limit_reservations_active ON limit_reservations (customer_id, direction)
    WHERE status = 'ACTIVE';

-- ---------- Recipient fees ----------
CREATE TABLE fee_invoices (
    fee_invoice_id                     text PRIMARY KEY,
    customer_id                        text NOT NULL REFERENCES customers,
    wallet_id                          text NOT NULL,
    pricing_profile                    text NOT NULL DEFAULT 'BIT_P2P' CHECK (pricing_profile = 'BIT_P2P'),
    business_month                     text NOT NULL CHECK (business_month ~ '^\d{4}-(0[1-9]|1[0-2])$'),
    period_start                       timestamptz NOT NULL,
    period_end                         timestamptz NOT NULL CHECK (period_end > period_start),
    due_at                             timestamptz NOT NULL,
    invoice_version                    integer NOT NULL DEFAULT 1 CHECK (invoice_version > 0),
    invoice_total_agorot               bigint NOT NULL CHECK (invoice_total_agorot > 0),
    paid_amount_agorot                 bigint NOT NULL DEFAULT 0,
    outstanding_amount_agorot          bigint GENERATED ALWAYS AS
        (invoice_total_agorot - paid_amount_agorot) STORED,
    status                             text NOT NULL CHECK (status IN
        ('DUE', 'COLLECTING', 'RECONCILIATION_REQUIRED', 'OUTSTANDING', 'PAID')),
    collection_method                  text CHECK (collection_method IN ('CARD', 'WALLET')),
    collection_authorization_reference text,
    collection_operation_id            text UNIQUE REFERENCES operations,
    collection_attempt_count           integer NOT NULL DEFAULT 0,
    last_attempted_at                  timestamptz,
    card_id                            text REFERENCES synthetic_cards,
    reserved_credit_agorot             bigint NOT NULL DEFAULT 0 CHECK (reserved_credit_agorot >= 0),
    gateway_idempotency_key            text UNIQUE,
    gateway_reference                  text UNIQUE,
    gateway_status                     text CHECK (gateway_status IN
        ('NOT_REQUESTED', 'PENDING', 'CONFIRMED', 'DECLINED', 'UNKNOWN')),
    ledger_transaction_id              text UNIQUE REFERENCES ledger_transactions,
    paid_at                            timestamptz,
    failure_reason                     text,
    row_version                        integer NOT NULL DEFAULT 1,
    UNIQUE (customer_id, pricing_profile, business_month),
    FOREIGN KEY (wallet_id, customer_id) REFERENCES accounts (account_id, customer_id),
    FOREIGN KEY (card_id, customer_id) REFERENCES synthetic_cards (card_id, customer_id),
    CHECK (paid_amount_agorot = CASE WHEN status = 'PAID' THEN invoice_total_agorot ELSE 0 END),
    CHECK ((status = 'PAID') = (ledger_transaction_id IS NOT NULL AND paid_at IS NOT NULL))
);

-- One row per completed BIT_P2P transfer, also when the fee is zero. The calculation is never redone.
CREATE TABLE fee_accruals (
    fee_accrual_id                text PRIMARY KEY,
    source_operation_id           text NOT NULL UNIQUE REFERENCES operations,
    source_operation_version      integer NOT NULL,
    source_transfer_request_id    text NOT NULL UNIQUE REFERENCES transfer_requests,
    source_ledger_transaction_id  text NOT NULL UNIQUE REFERENCES ledger_transactions,
    pricing_profile               text NOT NULL DEFAULT 'BIT_P2P' CHECK (pricing_profile = 'BIT_P2P'),
    recipient_customer_id         text NOT NULL REFERENCES customers,
    recipient_wallet_id           text NOT NULL REFERENCES accounts,
    fee_policy_version            text NOT NULL REFERENCES fee_policy_versions,
    business_year                 integer NOT NULL,
    business_month                text NOT NULL,
    received_amount_agorot        bigint NOT NULL CHECK (received_amount_agorot > 0),
    annual_received_before_agorot bigint NOT NULL CHECK (annual_received_before_agorot >= 0),
    annual_received_after_agorot  bigint NOT NULL,
    free_threshold_agorot         bigint NOT NULL,
    taxable_increment_agorot      bigint NOT NULL,
    applied_fee_rate              numeric(9, 6) NOT NULL,
    fee_amount_agorot             bigint NOT NULL CHECK (fee_amount_agorot >= 0),
    accrued_at                    timestamptz NOT NULL,
    status                        text NOT NULL
        CHECK (status IN ('NO_FEE', 'ACCRUED', 'INVOICED', 'SETTLED')),
    fee_invoice_id                text REFERENCES fee_invoices,
    row_version                   integer NOT NULL DEFAULT 1,
    CHECK (annual_received_after_agorot = annual_received_before_agorot + received_amount_agorot),
    CHECK (taxable_increment_agorot =
           greatest(0, annual_received_after_agorot - free_threshold_agorot)
           - greatest(0, annual_received_before_agorot - free_threshold_agorot)),
    CHECK (fee_amount_agorot = round(taxable_increment_agorot * applied_fee_rate)),
    CHECK ((status = 'NO_FEE') = (fee_amount_agorot = 0)),
    CHECK ((status IN ('INVOICED', 'SETTLED')) = (fee_invoice_id IS NOT NULL))
);

DO $$
DECLARE t text;
BEGIN
    FOREACH t IN ARRAY ARRAY['transfer_requests', 'payment_requests', 'withdrawal_requests',
        'synthetic_cards', 'card_funding_requests', 'deposit_positions', 'fee_invoices', 'fee_accruals'] LOOP
        EXECUTE format('CREATE TRIGGER row_version BEFORE UPDATE ON %I
                        FOR EACH ROW EXECUTE FUNCTION bump_row_version()', t);
    END LOOP;
END $$;

CREATE TRIGGER final_status BEFORE UPDATE ON transfer_requests FOR EACH ROW
    EXECUTE FUNCTION protect_final_status('POSTED', 'REJECTED', 'CANCELLED', 'EXPIRED', 'BLOCKED');
CREATE TRIGGER final_status BEFORE UPDATE ON payment_requests FOR EACH ROW
    EXECUTE FUNCTION protect_final_status('PAID', 'REJECTED', 'CANCELLED', 'EXPIRED');
CREATE TRIGGER final_status BEFORE UPDATE ON withdrawal_requests FOR EACH ROW
    EXECUTE FUNCTION protect_final_status('POSTED', 'REJECTED', 'CANCELLED', 'EXPIRED');
CREATE TRIGGER final_status BEFORE UPDATE ON card_funding_requests FOR EACH ROW
    EXECUTE FUNCTION protect_final_status('POSTED', 'DECLINED', 'CANCELLED', 'EXPIRED');
CREATE TRIGGER final_status BEFORE UPDATE ON deposit_positions FOR EACH ROW
    EXECUTE FUNCTION protect_final_status('MATURED');
CREATE TRIGGER final_status BEFORE UPDATE ON fee_invoices FOR EACH ROW
    EXECUTE FUNCTION protect_final_status('PAID');
CREATE TRIGGER final_status BEFORE UPDATE ON fee_accruals FOR EACH ROW
    EXECUTE FUNCTION protect_final_status('NO_FEE', 'SETTLED');
CREATE TRIGGER final_status BEFORE UPDATE ON limit_reservations FOR EACH ROW
    EXECUTE FUNCTION protect_final_status('CONSUMED', 'RELEASED');
