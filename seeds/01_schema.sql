-- seeds/01_schema.sql
-- Create schema and seed data
-- This script is idempotent

-- Create users table
CREATE TABLE IF NOT EXISTS users (
    id BIGSERIAL PRIMARY KEY,
    name VARCHAR(255) NOT NULL,
    email VARCHAR(255) NOT NULL UNIQUE,
    created_at TIMESTAMP WITH TIME ZONE NOT NULL,
    updated_at TIMESTAMP WITH TIME ZONE NOT NULL,
    is_deleted BOOLEAN NOT NULL DEFAULT FALSE
);

-- Create index on updated_at for efficient CDC queries
CREATE INDEX IF NOT EXISTS idx_users_updated_at ON users(updated_at);

-- Create watermarks table
CREATE TABLE IF NOT EXISTS watermarks (
    id SERIAL PRIMARY KEY,
    consumer_id VARCHAR(255) NOT NULL UNIQUE,
    last_exported_at TIMESTAMP WITH TIME ZONE NOT NULL,
    updated_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW()
);

-- Create jobs table for async job tracking
CREATE TABLE IF NOT EXISTS export_jobs (
    id VARCHAR(36) PRIMARY KEY,
    consumer_id VARCHAR(255) NOT NULL,
    export_type VARCHAR(50) NOT NULL,
    status VARCHAR(50) NOT NULL DEFAULT 'started',
    output_filename VARCHAR(500),
    rows_exported INTEGER,
    error_message TEXT,
    started_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW(),
    completed_at TIMESTAMP WITH TIME ZONE,
    duration_ms INTEGER
);

CREATE INDEX IF NOT EXISTS idx_export_jobs_consumer_id ON export_jobs(consumer_id);

-- Seed users table if empty
DO $$
DECLARE
    v_count INTEGER;
    v_batch_size INTEGER := 10000;
    v_total INTEGER := 110000;
    v_batches INTEGER;
    v_i INTEGER;
    v_deleted_pct FLOAT := 0.015; -- 1.5% deleted
BEGIN
    SELECT COUNT(*) INTO v_count FROM users;

    IF v_count >= 100000 THEN
        RAISE NOTICE 'Users table already seeded with % rows. Skipping.', v_count;
        RETURN;
    END IF;

    RAISE NOTICE 'Seeding users table with % records...', v_total;

    v_batches := CEIL(v_total::FLOAT / v_batch_size);

    FOR v_i IN 1..v_batches LOOP
        INSERT INTO users (name, email, created_at, updated_at, is_deleted)
        SELECT
            -- Generate realistic names
            (ARRAY[
                'James','Mary','John','Patricia','Robert','Jennifer','Michael','Linda',
                'William','Barbara','David','Elizabeth','Richard','Susan','Joseph','Jessica',
                'Thomas','Sarah','Charles','Karen','Christopher','Lisa','Daniel','Nancy',
                'Matthew','Betty','Anthony','Margaret','Mark','Sandra','Donald','Ashley',
                'Steven','Dorothy','Paul','Kimberly','Andrew','Emily','Kenneth','Donna',
                'George','Michelle','Joshua','Carol','Kevin','Amanda','Brian','Melissa',
                'Edward','Deborah','Ronald','Stephanie','Timothy','Rebecca','Jason','Sharon',
                'Jeffrey','Laura','Ryan','Cynthia','Jacob','Kathleen','Gary','Amy',
                'Nicholas','Angela','Eric','Shirley','Jonathan','Anna','Stephen','Brenda'
            ])[FLOOR(RANDOM() * 72 + 1)::INT]
            || ' ' ||
            (ARRAY[
                'Smith','Johnson','Williams','Brown','Jones','Garcia','Miller','Davis',
                'Rodriguez','Martinez','Hernandez','Lopez','Gonzalez','Wilson','Anderson',
                'Thomas','Taylor','Moore','Jackson','Martin','Lee','Perez','Thompson',
                'White','Harris','Sanchez','Clark','Ramirez','Lewis','Robinson','Walker',
                'Young','Allen','King','Wright','Scott','Torres','Nguyen','Hill','Flores',
                'Green','Adams','Nelson','Baker','Hall','Rivera','Campbell','Mitchell',
                'Carter','Roberts','Phillips','Evans','Turner','Diaz','Parker','Cruz',
                'Edwards','Collins','Reyes','Stewart','Morris','Morales','Murphy','Cook'
            ])[FLOOR(RANDOM() * 64 + 1)::INT],

            -- Unique email
            'user_' || (v_i * v_batch_size + generate_series)::TEXT
            || '_' || FLOOR(RANDOM() * 9000 + 1000)::TEXT
            || '@'
            || (ARRAY['gmail.com','yahoo.com','outlook.com','hotmail.com','example.com',
                       'protonmail.com','icloud.com','aol.com','mail.com','zoho.com']
               )[FLOOR(RANDOM() * 10 + 1)::INT],

            -- created_at spread over last 30 days
            NOW() - (RANDOM() * INTERVAL '30 days'),

            -- updated_at: same as created_at initially, some updated more recently
            CASE
                WHEN RANDOM() < 0.3
                THEN NOW() - (RANDOM() * INTERVAL '7 days')  -- recently updated 30%
                ELSE NOW() - (RANDOM() * INTERVAL '30 days') -- older updates 70%
            END,

            -- is_deleted: ~1.5% soft deleted
            (RANDOM() < v_deleted_pct)

        FROM generate_series(1, LEAST(v_batch_size, v_total - (v_i - 1) * v_batch_size));

        RAISE NOTICE 'Inserted batch % / %', v_i, v_batches;
    END LOOP;

    -- Fix updated_at to always be >= created_at
    UPDATE users SET updated_at = created_at WHERE updated_at < created_at;

    SELECT COUNT(*) INTO v_count FROM users;
    RAISE NOTICE 'Seeding complete. Total users: %', v_count;
END;
$$;
