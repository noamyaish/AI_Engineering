-- Accounts, append-only ledger, operations, approvals, holds, audit and outbox.

-- ---------- Exercise clock ----------
CREATE TABLE exercise_clock (
    singleton    boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    clock_offset interval NOT NULL DEFAULT '0'
);
INSERT INTO exercise_clock DEFAULT VALUES;

-- Every service uses this instead of now(), so the exercise date can be advanced.
CREATE FUNCTION business_now() RETURNS timestamptz LANGUAGE sql VOLATILE AS
$$ SELECT clock_timestamp() + clock_offset FROM exercise_clock $$;

-- ---------- Shared guards ----------
CREATE FUNCTION reject_change() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION '% is append-only', TG_TABLE_NAME USING ERRCODE = 'restrict_violation';
END $$;

CREATE FUNCTION bump_row_version() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    NEW.row_version := OLD.row_version + 1;
    RETURN NEW;
END $$;

-- Trigger arguments list the final statuses. A final status can never change.
CREATE FUNCTION protect_final_status() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF OLD.status = ANY (TG_ARGV) AND NEW.status IS DISTINCT FROM OLD.status THEN
        RAISE EXCEPTION '% is already final: %', TG_TABLE_NAME, OLD.status
            USING ERRCODE = 'restrict_violation';
    END IF;
    RETURN NEW;
END $$;

-- ---------- Accounts ----------
-- posted_balance_agorot is maintained only by the ledger trigger below.
CREATE TABLE accounts (
    account_id            text PRIMARY KEY,
    account_type          text NOT NULL CHECK (account_type IN ('WALLET', 'DEPOSIT', 'SYSTEM')),
    customer_id           text REFERENCES customers,
    currency              text NOT NULL DEFAULT 'ILS' CHECK (currency = 'ILS'),
    posted_balance_agorot bigint NOT NULL DEFAULT 0,
    created_at            timestamptz NOT NULL DEFAULT now(),
    UNIQUE (customer_id, account_type),
    UNIQUE (account_id, customer_id),
    CHECK ((account_type = 'SYSTEM') = (customer_id IS NULL)),
    CHECK (account_type = 'SYSTEM' OR posted_balance_agorot >= 0)
);

INSERT INTO accounts (account_id, account_type) VALUES
    ('SYS-FUNDING', 'SYSTEM'),
    ('SYS-SERVICE-FEES', 'SYSTEM'),
    ('SYS-P2P-FEE-REVENUE', 'SYSTEM'),
    ('SYS-WITHDRAWAL-EXTERNAL', 'SYSTEM'),
    ('SYS-CARD-FUNDING', 'SYSTEM'),
    ('SYS-CARD-CLEARING', 'SYSTEM'),
    ('SYS-DEPOSIT-INTEREST', 'SYSTEM');

-- ---------- Operations ----------
-- One row per business operation. Its status lives in the table of that operation type.
CREATE TABLE operations (
    operation_id        text PRIMARY KEY,
    operation_type      text NOT NULL CHECK (operation_type IN (
        'OPENING_BALANCE', 'SERVICE_CHARGE', 'TRANSFER', 'PAYMENT_REQUEST', 'WITHDRAWAL',
        'CARD_FUNDING', 'DEPOSIT_OPEN', 'DEPOSIT_REDEMPTION', 'FEE_COLLECTION', 'PLAN_CHANGE')),
    pricing_profile     text NOT NULL CHECK (pricing_profile IN ('LEGACY_SERVICE_LAB', 'BIT_P2P')),
    initiated_by        text NOT NULL,
    idempotency_key     text NOT NULL,
    request_fingerprint text NOT NULL,
    correlation_id      text NOT NULL,
    created_at          timestamptz NOT NULL,
    UNIQUE (initiated_by, idempotency_key),
    UNIQUE (operation_id, operation_type)
);

-- ---------- Ledger ----------
CREATE TABLE ledger_transactions (
    ledger_transaction_id text PRIMARY KEY,
    operation_id          text NOT NULL UNIQUE REFERENCES operations,
    operation_version     integer NOT NULL CHECK (operation_version > 0),
    occurred_at           timestamptz NOT NULL,
    recorded_at           timestamptz NOT NULL DEFAULT now(),
    description           text,
    created_xid           xid8 NOT NULL DEFAULT pg_current_xact_id()
);

-- Positive amount adds to the account, negative amount takes from it.
CREATE TABLE ledger_entries (
    ledger_transaction_id text NOT NULL REFERENCES ledger_transactions,
    entry_no              smallint NOT NULL CHECK (entry_no > 0),
    account_id            text NOT NULL REFERENCES accounts,
    entry_kind            text NOT NULL
        CHECK (entry_kind IN ('PRINCIPAL', 'FEE', 'INTEREST', 'OPENING')),
    amount_agorot         bigint NOT NULL CHECK (amount_agorot <> 0),
    currency              text NOT NULL DEFAULT 'ILS' CHECK (currency = 'ILS'),
    PRIMARY KEY (ledger_transaction_id, entry_no)
);
CREATE INDEX ledger_entries_account ON ledger_entries (account_id);

CREATE FUNCTION apply_ledger_entry() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM ledger_transactions
                   WHERE ledger_transaction_id = NEW.ledger_transaction_id
                     AND created_xid = pg_current_xact_id()) THEN
        RAISE EXCEPTION 'cannot add entries to a completed ledger transaction'
            USING ERRCODE = 'restrict_violation';
    END IF;
    PERFORM set_config('app.ledger_write', 'on', true);
    UPDATE accounts SET posted_balance_agorot = posted_balance_agorot + NEW.amount_agorot
    WHERE account_id = NEW.account_id;
    PERFORM set_config('app.ledger_write', 'off', true);
    RETURN NULL;
END $$;
CREATE TRIGGER ledger_entry_applied AFTER INSERT ON ledger_entries
    FOR EACH ROW EXECUTE FUNCTION apply_ledger_entry();

-- Guards against accidental balance edits in code; it is not a security boundary.
CREATE FUNCTION protect_balance() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF (TG_OP = 'INSERT' AND NEW.posted_balance_agorot <> 0)
       OR (TG_OP = 'UPDATE' AND NEW.posted_balance_agorot <> OLD.posted_balance_agorot
           AND current_setting('app.ledger_write', true) IS DISTINCT FROM 'on') THEN
        RAISE EXCEPTION 'balances change only through ledger entries'
            USING ERRCODE = 'restrict_violation';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER balance_protected BEFORE INSERT OR UPDATE ON accounts
    FOR EACH ROW EXECUTE FUNCTION protect_balance();

-- Checked at commit: at least two entries, and they sum to zero.
CREATE FUNCTION check_ledger_balanced() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    entry_count integer;
    total       numeric;
BEGIN
    SELECT count(*), coalesce(sum(amount_agorot), 0) INTO entry_count, total
    FROM ledger_entries WHERE ledger_transaction_id = NEW.ledger_transaction_id;
    IF entry_count < 2 OR total <> 0 THEN
        RAISE EXCEPTION 'ledger transaction % is not balanced (entries %, sum %)',
            NEW.ledger_transaction_id, entry_count, total USING ERRCODE = 'check_violation';
    END IF;
    RETURN NULL;
END $$;
CREATE CONSTRAINT TRIGGER ledger_balanced AFTER INSERT ON ledger_transactions
    DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION check_ledger_balanced();

-- ---------- Approvals ----------
-- What a person agreed to, exactly as it was shown. terms_version covers a re-quoted fee.
CREATE TABLE approvals (
    approval_id       text PRIMARY KEY,
    operation_id      text NOT NULL REFERENCES operations,
    operation_version integer NOT NULL CHECK (operation_version > 0),
    terms_version     integer NOT NULL DEFAULT 1 CHECK (terms_version > 0),
    approval_role     text NOT NULL
        CHECK (approval_role IN ('SENDER', 'RECIPIENT', 'OWNER', 'PAYER')),
    decision          text NOT NULL CHECK (decision IN ('APPROVED', 'REJECTED')),
    user_id           text NOT NULL REFERENCES app_users,
    terms_shown       jsonb NOT NULL,
    decided_at        timestamptz NOT NULL,
    UNIQUE (operation_id, operation_version, terms_version, approval_role)
);

-- ---------- Holds ----------
-- A hold lowers the available balance only. posted balance is unchanged.
CREATE TABLE wallet_holds (
    hold_id                text PRIMARY KEY,
    operation_id           text NOT NULL,
    operation_type         text NOT NULL CHECK (operation_type IN ('TRANSFER', 'WITHDRAWAL')),
    operation_version      integer NOT NULL CHECK (operation_version > 0),
    wallet_id              text NOT NULL REFERENCES accounts,
    held_amount_agorot     bigint NOT NULL CHECK (held_amount_agorot > 0),
    currency               text NOT NULL DEFAULT 'ILS' CHECK (currency = 'ILS'),
    status                 text NOT NULL DEFAULT 'ACTIVE'
        CHECK (status IN ('ACTIVE', 'CONSUMED', 'RELEASED')),
    held_at                timestamptz NOT NULL,
    expires_at             timestamptz NOT NULL,
    closed_at              timestamptz,
    release_reason         text,
    posting_transaction_id text UNIQUE REFERENCES ledger_transactions,
    row_version            integer NOT NULL DEFAULT 1,
    UNIQUE (operation_id, operation_version),
    FOREIGN KEY (operation_id, operation_type) REFERENCES operations (operation_id, operation_type),
    CHECK (expires_at > held_at),
    CHECK ((status = 'ACTIVE') = (closed_at IS NULL)),
    CHECK ((status = 'CONSUMED') = (posting_transaction_id IS NOT NULL)),
    CHECK ((status = 'RELEASED') = (release_reason IS NOT NULL))
);
CREATE INDEX wallet_holds_active ON wallet_holds (wallet_id) WHERE status = 'ACTIVE';

CREATE VIEW wallet_balances AS
SELECT a.account_id AS wallet_id,
       a.customer_id,
       a.currency,
       a.posted_balance_agorot,
       coalesce(h.held, 0)::bigint AS held_agorot,
       (a.posted_balance_agorot - coalesce(h.held, 0))::bigint AS available_balance_agorot
FROM accounts a
LEFT JOIN (SELECT wallet_id, sum(held_amount_agorot) AS held
           FROM wallet_holds WHERE status = 'ACTIVE' GROUP BY wallet_id) h
       ON h.wallet_id = a.account_id
WHERE a.account_type = 'WALLET';

-- ---------- Audit and outbox ----------
CREATE TABLE audit_log (
    audit_id       bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    occurred_at    timestamptz NOT NULL,
    actor_id       text NOT NULL,
    action         text NOT NULL,
    entity_type    text NOT NULL,
    entity_id      text NOT NULL,
    correlation_id text NOT NULL,
    details        jsonb NOT NULL DEFAULT '{}'
);

-- Written in the same transaction as the change it describes. The publisher sets published_at.
CREATE TABLE outbox_events (
    event_id              text PRIMARY KEY,
    event_sequence        bigint GENERATED ALWAYS AS IDENTITY UNIQUE,
    event_type            text NOT NULL,
    event_category        text NOT NULL
        CHECK (event_category IN ('CASH_MOVEMENT', 'NONCASH_OBLIGATION', 'STATE_CHANGE')),
    schema_version        integer NOT NULL DEFAULT 1,
    entity_type           text NOT NULL,
    entity_id             text NOT NULL,
    entity_version        integer NOT NULL CHECK (entity_version > 0),
    operation_id          text REFERENCES operations,
    operation_type        text,
    operation_version     integer,
    ledger_transaction_id text REFERENCES ledger_transactions,
    pricing_profile       text,
    status                text NOT NULL,
    currency              text NOT NULL DEFAULT 'ILS',
    amounts_agorot        jsonb NOT NULL DEFAULT '{}',
    sender_id             text,
    recipient_id          text,
    account_refs          jsonb NOT NULL DEFAULT '[]',
    occurred_at           timestamptz NOT NULL,
    recorded_at           timestamptz NOT NULL DEFAULT now(),
    correlation_id        text NOT NULL,
    payload               jsonb NOT NULL DEFAULT '{}',
    published_at          timestamptz,
    CHECK ((event_category = 'CASH_MOVEMENT') = (ledger_transaction_id IS NOT NULL)),
    CHECK (event_category <> 'CASH_MOVEMENT'
           OR (operation_id IS NOT NULL AND operation_type IS NOT NULL
               AND operation_version IS NOT NULL AND pricing_profile IS NOT NULL))
);
CREATE INDEX outbox_unpublished ON outbox_events (event_sequence) WHERE published_at IS NULL;

CREATE FUNCTION protect_outbox_event() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF to_jsonb(NEW) - 'published_at' <> to_jsonb(OLD) - 'published_at' THEN
        RAISE EXCEPTION 'only published_at may change on an outbox event'
            USING ERRCODE = 'restrict_violation';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER outbox_content_fixed BEFORE UPDATE ON outbox_events
    FOR EACH ROW EXECUTE FUNCTION protect_outbox_event();
CREATE TRIGGER outbox_no_delete BEFORE DELETE OR TRUNCATE ON outbox_events
    FOR EACH STATEMENT EXECUTE FUNCTION reject_change();

DO $$
DECLARE t text;
BEGIN
    FOREACH t IN ARRAY ARRAY['ledger_transactions', 'ledger_entries', 'approvals', 'audit_log'] LOOP
        EXECUTE format('CREATE TRIGGER append_only BEFORE UPDATE OR DELETE OR TRUNCATE ON %I
                        FOR EACH STATEMENT EXECUTE FUNCTION reject_change()', t);
    END LOOP;
END $$;

CREATE TRIGGER row_version BEFORE UPDATE ON wallet_holds
    FOR EACH ROW EXECUTE FUNCTION bump_row_version();
CREATE TRIGGER final_status BEFORE UPDATE ON wallet_holds
    FOR EACH ROW EXECUTE FUNCTION protect_final_status('CONSUMED', 'RELEASED');
