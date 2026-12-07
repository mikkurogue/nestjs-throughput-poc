-- The laravel-rs-throughput-poc schema, as its migrations compile on PostgreSQL
-- (laravel-rust 0.2: `id()` → bigserial, `timestamp` → timestamp(6), `string` → varchar(255),
-- medium/long text → text). Both apps can run against the same database.
--
--   npm run migrate        (idempotent: skips when `migrations` already exists)

CREATE TABLE migrations (
    id serial PRIMARY KEY,
    migration varchar(255) NOT NULL,
    batch integer NOT NULL
);

-- 0001_01_01_000000_create_users_table
CREATE TABLE users (
    id bigserial PRIMARY KEY,
    name varchar(255) NOT NULL,
    email varchar(255) NOT NULL,
    email_verified_at timestamp(6) without time zone NULL,
    password varchar(255) NOT NULL,
    remember_token varchar(100) NULL,
    created_at timestamp(6) without time zone NULL,
    updated_at timestamp(6) without time zone NULL,
    CONSTRAINT users_email_unique UNIQUE (email)
);

CREATE TABLE sessions (
    id varchar(255) PRIMARY KEY,
    user_id bigint NULL,
    ip_address varchar(45) NULL,
    user_agent text NULL,
    payload text NOT NULL,
    last_activity timestamp(6) without time zone NOT NULL
);
CREATE INDEX sessions_user_id_index ON sessions (user_id);
CREATE INDEX sessions_last_activity_index ON sessions (last_activity);

-- 0001_01_01_000001_create_cache_table (laravel::cache::tables!)
CREATE TABLE cache (
    key varchar(255) PRIMARY KEY,
    value text NOT NULL,
    expiration timestamp(6) without time zone NOT NULL
);
CREATE INDEX cache_expiration_index ON cache (expiration);

CREATE TABLE cache_locks (
    key varchar(255) PRIMARY KEY,
    owner varchar(255) NOT NULL,
    expiration timestamp(6) without time zone NOT NULL
);
CREATE INDEX cache_locks_expiration_index ON cache_locks (expiration);

-- 0001_01_01_000002_create_jobs_table (laravel::queue::tables!)
CREATE TABLE jobs (
    id bigserial PRIMARY KEY,
    queue varchar(255) NOT NULL,
    payload text NOT NULL,
    attempts integer NOT NULL DEFAULT 0,
    reserved_at timestamp(6) without time zone NULL,
    available_at timestamp(6) without time zone NOT NULL,
    created_at timestamp(6) without time zone NOT NULL
);
CREATE INDEX jobs_queue_id_index ON jobs (queue, id);

CREATE TABLE failed_jobs (
    id bigserial PRIMARY KEY,
    job_id varchar(36) NOT NULL,
    connection varchar(255) NOT NULL,
    queue varchar(255) NOT NULL,
    payload text NOT NULL,
    error text NOT NULL,
    failed_at timestamp(6) without time zone NOT NULL,
    CONSTRAINT failed_jobs_job_id_unique UNIQUE (job_id)
);
CREATE INDEX failed_jobs_connection_queue_failed_at_index ON failed_jobs (connection, queue, failed_at);

CREATE TABLE job_batches (
    id varchar(36) PRIMARY KEY,
    name varchar(255) NULL,
    total_jobs integer NOT NULL,
    pending_jobs integer NOT NULL,
    failed_jobs integer NOT NULL,
    options text NOT NULL,
    created_at timestamp(6) without time zone NOT NULL,
    cancelled_at timestamp(6) without time zone NULL,
    finished_at timestamp(6) without time zone NULL
);

CREATE TABLE job_batch_jobs (
    batch_id varchar(36) NOT NULL,
    job_id varchar(36) NOT NULL,
    status varchar(16) NOT NULL,
    PRIMARY KEY (batch_id, job_id)
);

-- 2026_12_01_202611_create_chuds_table + 2026_12_01_203953_add_name_to_chuds_table
CREATE TABLE chuds (
    id bigserial PRIMARY KEY,
    created_at timestamp(6) without time zone NULL,
    updated_at timestamp(6) without time zone NULL
);
ALTER TABLE chuds ADD COLUMN name varchar(255) NOT NULL;

INSERT INTO migrations (migration, batch) VALUES
    ('0001_01_01_000000_create_users_table', 1),
    ('0001_01_01_000001_create_cache_table', 1),
    ('0001_01_01_000002_create_jobs_table', 1),
    ('2026_12_01_202611_create_chuds_table', 1),
    ('2026_12_01_203953_add_name_to_chuds_table', 1);
