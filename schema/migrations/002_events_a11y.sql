-- Migration 002: Event System A11y + i18n Fields
-- Date: 2025-11-01
-- Description: Extends events table with severity, symbol, summary for accessible output

-- Add new columns to events table (preserves append-only)
ALTER TABLE events ADD COLUMN severity TEXT NOT NULL DEFAULT 'info';
ALTER TABLE events ADD COLUMN symbol TEXT NOT NULL DEFAULT '…';
ALTER TABLE events ADD COLUMN summary TEXT NOT NULL DEFAULT '';
ALTER TABLE events ADD COLUMN details_text TEXT NULL;
ALTER TABLE events ADD COLUMN category TEXT NOT NULL DEFAULT 'system';
ALTER TABLE events ADD COLUMN duration_ms INTEGER NULL;

-- Create index on severity for filtering
CREATE INDEX IF NOT EXISTS idx_events_severity ON events(severity);

-- Create index on category
CREATE INDEX IF NOT EXISTS idx_events_category ON events(category);

-- Note: details column renamed conceptually to details_json in code
-- (SQLite column remains 'details' for backward compat)
